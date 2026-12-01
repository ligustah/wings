package wings

import (
	"flag"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Provider builds a [Provisioner] from command-line flags, so a program names no
// cloud and `-target remote -provider gcp` decides at runtime. Register one from
// init like a database driver:
//
//	func init() { wings.RegisterProvider(&provider{}) }
//
// Each provider's flags are prefixed with its name (a "project" flag becomes
// -gcp.project, also accepted as -gcp-project for shells such as PowerShell that
// split an unquoted argument at the dot), so several can be linked in at once.
type Provider interface {
	// Name is how -provider selects this one. Lowercase, no dots.
	Name() string

	// Flags registers the provider's options on fs; wings prefixes each with Name.
	Flags(fs *flag.FlagSet)

	// New builds the provisioner once flags are parsed, returning an error naming
	// any missing flag.
	New() (Provisioner, error)
}

var (
	providerMu sync.RWMutex
	providers  = map[string]Provider{}
)

// RegisterProvider makes p selectable with -provider. Call it from init. Panics
// on a duplicate or empty name.
func RegisterProvider(p Provider) {
	name := p.Name()
	if name == "" {
		panic("wings: a provider must have a name")
	}
	providerMu.Lock()
	defer providerMu.Unlock()
	if _, dup := providers[name]; dup {
		panic(fmt.Sprintf("wings: provider %q is already registered", name))
	}
	providers[name] = p
}

// ProviderNames lists the registered providers, sorted.
func ProviderNames() []string {
	providerMu.RLock()
	defer providerMu.RUnlock()
	names := make([]string, 0, len(providers))
	for n := range providers {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func providerUsage() string {
	names := ProviderNames()
	if len(names) == 0 {
		return "which cloud to provision from (none linked into this binary)"
	}
	return "clouds to provision from for -target remote, priority order, each with an " +
		"optional :cap (e.g. gcp:8,aws), or auto for every one its flags configure (see -mix): " + strings.Join(names, " | ")
}

func lookupProvider(name string) (Provider, bool) {
	providerMu.RLock()
	defer providerMu.RUnlock()
	p, ok := providers[name]
	return p, ok
}

// registerProviderFlags exposes every provider's flags on fs, prefixed with its
// name — all of them, since which provider is selected is itself a parsed flag.
// Each is registered under both spellings, sharing one value.
func registerProviderFlags(fs *flag.FlagSet) {
	providerMu.RLock()
	defer providerMu.RUnlock()

	for _, name := range sortedKeys(providers) {
		p := providers[name]
		sub := flag.NewFlagSet(name, flag.ContinueOnError)
		p.Flags(sub)
		sub.VisitAll(func(f *flag.Flag) {
			dotted := name + "." + f.Name
			fs.Var(f.Value, dotted, f.Usage)
			fs.Var(f.Value, name+"-"+f.Name, "same as -"+dotted)
		})
	}
}

// resolveProvider builds the -target remote provisioner from -provider. The flag
// is a priority-ordered, comma-separated list, each entry an optional cap after a
// colon (-provider gcp:8,aws): fill gcp up to 8, the rest on aws. A single entry
// resolves to that provisioner alone; several become a [Provisioners] chain.
// "auto" is every linked provider its flags configure, combined as mix says.
func resolveProvider(list string, mix bool) (Provisioner, error) {
	if list == "auto" {
		return resolveAuto(mix)
	}
	names := ProviderNames()
	if len(names) == 0 {
		return nil, fmt.Errorf("-target=remote needs a provider and none is linked in.\n" +
			"Build with `wings build -providers gcp`, or export " +
			"`func Provisioner() wings.Provisioner` from your package for a cloud wings does not ship")
	}
	if list == "" {
		if len(names) == 1 {
			list = names[0]
		} else {
			return nil, fmt.Errorf("-provider is required: %s are linked in", strings.Join(names, ", "))
		}
	}

	var specs []ProvisionerSpec
	for entry := range strings.SplitSeq(list, ",") {
		spec, err := resolveProviderSpec(strings.TrimSpace(entry), names)
		if err != nil {
			return nil, err
		}
		specs = append(specs, spec)
	}
	if len(specs) == 1 {
		return specs[0].Provisioner, nil
	}
	return Provisioners(specs...), nil
}

// resolveAuto combines every provider that builds from the flags given, through
// the first's [Combiner] when it is one; those that do not build are left out.
func resolveAuto(mix bool) (Provisioner, error) {
	var provs []Provisioner
	var used, skipped []string
	for _, name := range ProviderNames() {
		p, _ := lookupProvider(name)
		prov, err := p.New()
		if err != nil {
			skipped = append(skipped, name+": "+err.Error())
			continue
		}
		provs, used = append(provs, prov), append(used, name)
	}
	if len(provs) == 0 {
		return nil, fmt.Errorf("-provider auto: no provider is configured:\n  %s", strings.Join(skipped, "\n  "))
	}
	slog.Info("wings: clouds for -provider auto", "using", used, "mix", mix, "left_out", skipped)
	if len(provs) == 1 {
		return provs[0], nil
	}
	if c, ok := provs[0].(Combiner); ok {
		return c.Combine(provs[1:], mix)
	}
	specs := make([]ProvisionerSpec, len(provs))
	for i, p := range provs {
		specs[i] = ProvisionerSpec{Provisioner: p}
	}
	return Provisioners(specs...), nil
}

func resolveProviderSpec(entry string, names []string) (ProvisionerSpec, error) {
	name, capStr, hasCap := strings.Cut(entry, ":")
	spec := ProvisionerSpec{}
	if hasCap {
		n, err := strconv.Atoi(capStr)
		if err != nil || n < 0 {
			return spec, fmt.Errorf("-provider %q: cap must be a non-negative integer", entry)
		}
		spec.Cap = n
	}

	p, ok := lookupProvider(name)
	if !ok {
		return spec, fmt.Errorf("unknown -provider %q; linked in: %s", name, strings.Join(names, ", "))
	}
	prov, err := p.New()
	if err != nil {
		return spec, fmt.Errorf("provider %s: %w", name, err)
	}
	spec.Provisioner = prov
	return spec, nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
