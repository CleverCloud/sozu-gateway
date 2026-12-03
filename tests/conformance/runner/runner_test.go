package runner

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/yaml"
	clientset "k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/gateway-api/conformance"
	"sigs.k8s.io/gateway-api/conformance/tests"
	"sigs.k8s.io/gateway-api/conformance/utils/suite"
	"sigs.k8s.io/gateway-api/pkg/features"
)

const upstreamRevision = "e26d183dbbc1bb782b78addbd26faba03955c152"

var (
	selectedTests  = flag.String("selected-tests", "", "Comma-separated exact upstream ShortNames; empty runs all selected profiles")
	catalog        = flag.Bool("catalog", false, "Print the pinned upstream test catalog without contacting Kubernetes")
	probeAddresses = flag.String("probe-addresses", "", "Published Service addresses to check from the runner, without changing Gateway addresses")
)

type catalogEntry struct {
	Name     string   `json:"name"`
	Features []string `json:"features"`
}

func testCatalog() []catalogEntry {
	entries := make([]catalogEntry, 0, len(tests.ConformanceTests))
	for _, test := range tests.ConformanceTests {
		entry := catalogEntry{Name: test.ShortName}
		for _, feature := range test.Features {
			entry.Features = append(entry.Features, string(feature))
		}
		sort.Strings(entry.Features)
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	return entries
}

// The suite deletes these in cleanup; run.py refuses to start over any that
// exist.
type clusterFixtures struct {
	Namespaces []string `json:"namespaces"`
	// Every other object a manifest declares without a namespace, which the
	// suite therefore creates cluster-wide.
	ClusterScoped []clusterObject `json:"clusterScoped"`
}

type clusterObject struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
}

// fixtures lists the cluster-scoped objects the pinned manifests declare, so
// run.py can check its guards against the suite rather than against a copy.
func fixtures(manifests fs.FS) (clusterFixtures, error) {
	namespaces, others := map[string]bool{}, map[clusterObject]bool{}
	err := fs.WalkDir(manifests, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".yaml") {
			return err
		}
		data, err := fs.ReadFile(manifests, path)
		if err != nil {
			return err
		}
		decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)
		for {
			var object struct {
				APIVersion string `json:"apiVersion"`
				Kind       string `json:"kind"`
				Metadata   struct {
					Name      string `json:"name"`
					Namespace string `json:"namespace"`
				} `json:"metadata"`
			}
			if err := decoder.Decode(&object); errors.Is(err, io.EOF) {
				return nil
			} else if err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			switch {
			case object.Kind == "" || object.Metadata.Namespace != "":
			case object.Kind == "Namespace" && object.APIVersion == "v1":
				namespaces[object.Metadata.Name] = true
			default:
				others[clusterObject{object.APIVersion, object.Kind, object.Metadata.Name}] = true
			}
		}
	})
	scoped := make([]clusterObject, 0, len(others))
	for object := range others {
		scoped = append(scoped, object)
	}
	sort.Slice(scoped, func(i, j int) bool {
		a, b := scoped[i], scoped[j]
		if a.APIVersion != b.APIVersion {
			return a.APIVersion < b.APIVersion
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.Name < b.Name
	})
	return clusterFixtures{sortedNames(namespaces), scoped}, err
}

type profileFeatures struct {
	Core     []string `json:"core"`
	Extended []string `json:"extended"`
}

// profiles lists the features of every upstream profile, so run.py can check
// that its core set is the one the suite enables for the profiles it runs.
func profiles() map[string]profileFeatures {
	names := func(set sets.Set[features.FeatureName]) []string {
		list := make([]string, 0, set.Len())
		for _, name := range sets.List(set) {
			list = append(list, string(name))
		}
		return list
	}
	found := map[string]profileFeatures{}
	for _, profile := range []suite.ConformanceProfile{
		suite.GatewayHTTPConformanceProfile, suite.GatewayTLSConformanceProfile,
		suite.GatewayTCPConformanceProfile, suite.GatewayUDPConformanceProfile,
		suite.GatewayGRPCConformanceProfile, suite.MeshHTTPConformanceProfile,
		suite.MeshGRPCConformanceProfile,
	} {
		found[string(profile.Name)] = profileFeatures{names(profile.CoreFeatures), names(profile.ExtendedFeatures)}
	}
	return found
}

func sortedNames(set map[string]bool) []string {
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func selection(raw string, entries []catalogEntry) (map[string]bool, error) {
	selected := map[string]bool{}
	if raw == "" {
		return selected, nil
	}
	known := map[string]bool{}
	for _, entry := range entries {
		known[entry.Name] = true
	}
	for _, name := range strings.Split(raw, ",") {
		if !known[name] {
			return nil, fmt.Errorf("unknown upstream ShortName %q", name)
		}
		if selected[name] {
			return nil, fmt.Errorf("duplicate upstream ShortName %q", name)
		}
		selected[name] = true
	}
	return selected, nil
}

func TestMain(m *testing.M) {
	flag.Parse()
	if *catalog {
		found, err := fixtures(conformance.Manifests)
		if err == nil {
			err = json.NewEncoder(os.Stdout).Encode(struct {
				Revision string                     `json:"revision"`
				Tests    []catalogEntry             `json:"tests"`
				Fixtures clusterFixtures            `json:"fixtures"`
				Profiles map[string]profileFeatures `json:"profiles"`
			}{upstreamRevision, testCatalog(), found, profiles()})
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		os.Exit(0)
	}
	if _, err := selection(*selectedTests, testCatalog()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	os.Exit(m.Run())
}

func TestSelection(t *testing.T) {
	entries := []catalogEntry{{Name: "HTTPRouteWeight"}, {Name: "UDPRoute"}}
	for _, raw := range []string{"httpRouteWeight", "HTTPRouteWeight,", "UDPRoute,UDPRoute", "DoesNotExist"} {
		_, err := selection(raw, entries)
		require.Error(t, err, raw)
	}
	got, err := selection("UDPRoute,HTTPRouteWeight", entries)
	require.NoError(t, err)
	require.Len(t, got, 2)
	got, err = selection("", entries)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestFixtures(t *testing.T) {
	found, err := fixtures(conformance.Manifests)
	require.NoError(t, err)
	require.Contains(t, found.Namespaces, "gateway-conformance-infra")
	require.Contains(t, found.ClusterScoped, clusterObject{
		"gateway.networking.k8s.io/v1", "GatewayClass", "gatewayclass-observed-generation-bump"})
	require.True(t, sort.StringsAreSorted(found.Namespaces))
	// Namespaced objects never count, whatever their kind.
	for _, object := range found.ClusterScoped {
		require.NotEqual(t, "HTTPRoute", object.Kind)
	}
}

func TestProfiles(t *testing.T) {
	found := profiles()
	require.Equal(t, []string{"Gateway", "HTTPRoute", "ReferenceGrant"}, found["GATEWAY-HTTP"].Core)
	require.Contains(t, found["GATEWAY-HTTP"].Extended, "HTTPRouteResponseHeaderModification")
	require.Contains(t, found["GATEWAY-UDP"].Core, "UDPRoute")
}

func TestGatewayConformance(t *testing.T) {
	selected, err := selection(*selectedTests, testCatalog())
	require.NoError(t, err)
	opts := conformance.DefaultOptions(t)
	require.Empty(t, opts.SkipTests, "select ShortNames through --selected-tests")
	require.Empty(t, opts.RunTest, "select ShortNames through --selected-tests")
	require.True(t, opts.CleanupBaseResources)
	require.True(t, opts.CleanupTestResources)
	if len(selected) != 0 {
		for _, test := range tests.ConformanceTests {
			if selected[test.ShortName] {
				// A requested test must execute rather than disappear behind
				// feature selection. These are run options, not product claims.
				opts.SupportedFeatures = append(opts.SupportedFeatures, test.Features...)
			} else {
				opts.SkipTests = append(opts.SkipTests, test.ShortName)
			}
		}
	}
	opts.RestConfig.QPS = 100
	opts.RestConfig.Burst = 200
	opts.ClientOptions.Scheme = opts.Client.Scheme()
	opts.Client, err = client.New(opts.RestConfig, opts.ClientOptions)
	require.NoError(t, err)
	opts.Clientset, err = clientset.NewForConfig(opts.RestConfig)
	require.NoError(t, err)
	for _, address := range strings.Split(*probeAddresses, ",") {
		if address == "" {
			continue
		}
		conn, err := net.DialTimeout("tcp", net.JoinHostPort(address, "80"), 10*time.Second)
		require.NoError(t, err, "published address must be reachable from the runner: %s", address)
		require.NoError(t, conn.Close())
	}
	t.Logf("Upstream %s; Kubernetes API QPS=100 burst=200", upstreamRevision)
	conformance.RunConformanceWithOptions(t, opts)
}
