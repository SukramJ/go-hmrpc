// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Command xmlrpcmethods writes the XML-RPC method catalogue (catalog_gen.go)
// and its reference page (docs/methods.md).
//
// Inputs, all in the repository:
//   - sources.json: every method rfd and hs485d register, with the
//     path:line in OpenCCU-Base that shows the registration, the arguments
//     and the effect;
//   - homegear.txt: the method names Homegear documents;
//   - the system.listMethods answers of BidCoS-RF, HmIP-RF and
//     VirtualDevices in the golden corpus;
//   - answered.txt: the methods a process answers without listing them,
//     each with the fixture that holds the answer.
//
// The BidCoS-RF answer must list exactly the rfd methods of sources.json;
// a difference stops the run, since one of the two witnesses is then out
// of date.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

type param struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Optional bool   `json:"optional"`
	Note     string `json:"note"`
}

type impl struct {
	Registration string  `json:"registration"`
	Params       []param `json:"params"`
	ParamsSource string  `json:"params_source"`
}

type source struct {
	Name       string `json:"name"`
	Effect     string `json:"effect"`
	EffectNote string `json:"effect_note"`
	ResendSafe bool   `json:"resend_safe"`
	Notes      string `json:"notes"`
	RFD        *impl  `json:"rfd"`
	HS485D     *impl  `json:"hs485d"`
}

type sources struct {
	Source   string   `json:"source"`
	Revision string   `json:"revision"`
	Methods  []source `json:"methods"`
}

type entry struct {
	source
	procs    []string
	homegear bool
}

func main() {
	root := flag.String("root", ".", "repository root")
	flag.Parse()
	if err := run(*root); err != nil {
		fmt.Fprintln(os.Stderr, "xmlrpcmethods:", err)
		os.Exit(1)
	}
}

func run(root string) error {
	gen := filepath.Join(root, "internal", "gen", "xmlrpcmethods")
	raw, err := os.ReadFile(filepath.Join(gen, "sources.json")) //nolint:gosec // repository path
	if err != nil {
		return err
	}
	var src sources
	if err := json.Unmarshal(raw, &src); err != nil {
		return fmt.Errorf("sources.json: %w", err)
	}
	hg, err := readNames(filepath.Join(gen, "homegear.txt"))
	if err != nil {
		return err
	}
	golden := filepath.Join(root, "hmrpctest", "golden", "xmlrpc")
	listed := map[string]map[string]bool{}
	for _, iface := range []string{"BidCoS-RF", "HmIP-RF", "VirtualDevices"} {
		if listed[iface], err = listMethods(filepath.Join(golden, iface, "system.listMethods.response")); err != nil {
			return err
		}
	}
	if err := addAnswered(filepath.Join(gen, "answered.txt"), filepath.Join(root, "hmrpctest", "golden"), listed); err != nil {
		return err
	}
	entries, err := build(src, hg, listed)
	if err != nil {
		return err
	}
	code, err := renderGo(entries, src.Revision)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(root, "catalog_gen.go"), code, 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, "docs", "methods.md"), renderMarkdown(entries, src.Revision), 0o600)
}

func readNames(path string) (map[string]bool, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // repository path
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for line := range strings.Lines(string(raw)) {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			out[line] = true
		}
	}
	return out, nil
}

// addAnswered adds the methods a process answers without listing them,
// each proven by a fixture that holds a fault-free answer.
func addAnswered(path, golden string, listed map[string]map[string]bool) error {
	raw, err := os.ReadFile(path) //nolint:gosec // repository path
	if err != nil {
		return err
	}
	for line := range strings.Lines(string(raw)) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Fields(line)
		if len(f) != 3 || listed[f[0]] == nil {
			return fmt.Errorf("answered.txt: bad line %q", line)
		}
		b, err := os.ReadFile(filepath.Join(golden, filepath.FromSlash(f[2]))) //nolint:gosec // repository path
		if err != nil {
			return err
		}
		mr, err := xmlrpc.DecodeResponse(bytes.NewReader(b))
		if err != nil || mr.Fault != nil {
			return fmt.Errorf("answered.txt: %s does not hold an answer", f[2])
		}
		listed[f[0]][f[1]] = true
	}
	return nil
}

func listMethods(path string) (map[string]bool, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // repository path
	if err != nil {
		return nil, err
	}
	mr, err := xmlrpc.DecodeResponse(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if mr.Fault != nil || len(mr.Params) != 1 {
		return nil, fmt.Errorf("%s: not a method list", path)
	}
	names, err := value.AsStrings(mr.Params[0])
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	out := map[string]bool{}
	for _, n := range names {
		out[n] = true
	}
	return out, nil
}

func build(src sources, homegear map[string]bool, listed map[string]map[string]bool) ([]entry, error) {
	byName := map[string]*entry{}
	var rfd []string
	for _, s := range src.Methods {
		if s.Effect != "read" && s.Effect != "write" {
			return nil, fmt.Errorf("%s: effect %q", s.Name, s.Effect)
		}
		if s.RFD == nil && s.HS485D == nil {
			return nil, fmt.Errorf("%s: no implementation cited", s.Name)
		}
		e := &entry{source: s}
		if s.RFD != nil {
			e.procs = append(e.procs, "ProcBidCosRF")
			rfd = append(rfd, s.Name)
		}
		if s.HS485D != nil {
			e.procs = append(e.procs, "ProcBidCosWired")
		}
		byName[s.Name] = e
	}
	slices.Sort(rfd)
	var witnessed []string
	for n := range listed["BidCoS-RF"] {
		witnessed = append(witnessed, n)
	}
	slices.Sort(witnessed)
	if !slices.Equal(rfd, witnessed) {
		return nil, errors.New("the rfd methods of sources.json differ from the BidCoS-RF system.listMethods fixture")
	}
	for iface, proc := range map[string]string{"HmIP-RF": "ProcHmIPRF", "VirtualDevices": "ProcVirtualDevices"} {
		for n := range listed[iface] {
			e, ok := byName[n]
			if !ok {
				e = &entry{source: source{Name: n}}
				byName[n] = e
			}
			e.procs = append(e.procs, proc)
		}
	}
	out := make([]entry, 0, len(byName))
	for n, e := range byName {
		e.homegear = homegear[n]
		slices.Sort(e.procs)
		out = append(out, *e)
	}
	for n := range homegear {
		if _, ok := byName[n]; !ok {
			return nil, fmt.Errorf("homegear.txt names %s, which no CCU process serves", n)
		}
	}
	slices.SortFunc(out, func(a, b entry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func (e entry) impl() *impl {
	if e.RFD != nil {
		return e.RFD
	}
	return e.HS485D
}

func (e entry) cite() string {
	var parts []string
	if e.RFD != nil {
		parts = append(parts, e.RFD.Registration)
	}
	if e.HS485D != nil && (e.RFD == nil || e.HS485D.Registration != e.RFD.Registration) {
		parts = append(parts, e.HS485D.Registration)
	}
	return strings.Join(parts, "; ")
}

func renderGo(entries []entry, rev string) ([]byte, error) {
	var b bytes.Buffer
	b.WriteString("// Code generated by internal/gen/xmlrpcmethods; DO NOT EDIT.\n\n")
	b.WriteString("// SPDX-License-Identifier: MIT\n// Copyright (C) 2026 The go-hmrpc Authors.\n\npackage hmrpc\n\n")
	fmt.Fprintf(&b, "// CatalogRevision is the OpenCCU-Base revision the catalogue's citations refer to.\nconst CatalogRevision = %q\n\n", rev)
	b.WriteString("var methodCatalog = []MethodInfo{\n")
	for _, e := range entries {
		fmt.Fprintf(&b, "\t{Name: %q, Processes: %s", e.Name, strings.Join(e.procs, " | "))
		if im := e.impl(); im != nil {
			effect := "EffectRead"
			if e.Effect == "write" {
				effect = "EffectWrite"
			}
			fmt.Fprintf(&b, ", Effect: %s, ResendSafe: %t", effect, e.ResendSafe)
			if len(im.Params) > 0 {
				b.WriteString(", Params: []Param{")
				for i, p := range im.Params {
					if i > 0 {
						b.WriteString(", ")
					}
					fmt.Fprintf(&b, "{Name: %q, Type: %q, Optional: %t}", p.Name, p.Type, p.Optional)
				}
				b.WriteString("}")
			}
			fmt.Fprintf(&b, ", Source: %q", e.cite())
		}
		if e.homegear {
			b.WriteString(", Homegear: true")
		}
		b.WriteString("},\n")
	}
	b.WriteString("}\n")
	return format.Source(b.Bytes())
}

func renderMarkdown(entries []entry, rev string) []byte {
	var b bytes.Buffer
	b.WriteString("<!-- Generated by internal/gen/xmlrpcmethods; DO NOT EDIT. -->\n\n")
	b.WriteString("# XML-RPC and BIN-RPC methods of the CCU interface processes\n\n")
	fmt.Fprintf(&b, "The methods of the CCU interface processes, as `hmrpc.Methods()` returns them. "+
		"Effect, resend safety and arguments are read from the open implementation in "+
		"[OpenCCU-Base](https://github.com/OpenCCU/OpenCCU-Base) at `%s` (rfd for BidCos-RF, hs485d for BidCos-Wired); "+
		"where both serve a method, the arguments listed are rfd's, and hs485d reads fewer for some "+
		"(no `mode` in `getParamset` and `getValue`, no `rx_mode` in `putParamset` and `setValue`), reads a third one in `init`, "+
		"ignores `replace_level` in `listReplaceableDevices` and takes any number of addresses in `updateFirmware`, where rfd takes one; "+
		"which methods HmIP-RF and VirtualDevices serve is witnessed by their `system.listMethods` answers "+
		"in the golden corpus (`hmrpctest/golden/xmlrpc`), and `system.multicall` of VirtualDevices, which its list leaves out, "+
		"by the answer to a call (`xmlrpc/VirtualDevices/system.multicall_valid.response`). A method only the HMIPServer serves has no open "+
		"implementation, so its effect is *unknown* and it counts as not resend-safe. "+
		"The Homegear column marks the methods [Homegear documents](https://ref.homegear.eu/rpc.html).\n\n", rev)
	b.WriteString("Resend-safe means that sending the call twice leaves the state of sending it once; whether to resend after a lost reply is the caller's decision.\n\n")
	b.WriteString("| Method | Processes | Effect | Resend-safe | Homegear | Arguments | Source |\n|---|---|---|---|---|---|---|\n")
	for _, e := range entries {
		procs := make([]string, 0, len(e.procs))
		for _, p := range e.procs {
			procs = append(procs, map[string]string{"ProcBidCosRF": "BidCos-RF", "ProcBidCosWired": "BidCos-Wired", "ProcHmIPRF": "HmIP-RF", "ProcVirtualDevices": "VirtualDevices"}[p])
		}
		effect, resend, args, cite := "unknown", "no", "", ""
		if im := e.impl(); im != nil {
			effect = e.Effect
			if e.EffectNote != "" {
				effect += ": " + e.EffectNote
			}
			if e.ResendSafe {
				resend = "yes"
			}
			ps := make([]string, 0, len(im.Params))
			for _, p := range im.Params {
				s := p.Name + " " + p.Type
				if p.Optional {
					s += " (optional)"
				}
				ps = append(ps, s)
			}
			args = strings.Join(ps, ", ")
			cite = "`" + e.cite() + "`"
		}
		hg := ""
		if e.homegear {
			hg = "yes"
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s | %s | %s | %s |\n", e.Name, strings.Join(procs, ", "), mdEscape(effect), resend, hg, mdEscape(args), cite)
	}
	b.WriteString("\n## Notes from the sources\n\n")
	for _, e := range entries {
		if e.Notes != "" {
			fmt.Fprintf(&b, "- `%s`: %s\n", e.Name, e.Notes)
		}
	}
	return b.Bytes()
}

func mdEscape(s string) string { return strings.ReplaceAll(s, "|", `\|`) }
