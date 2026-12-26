package mobile

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/dion"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

// Dynamic transports: signed packages replace the built-in implementation of the same transport while they are installed and healthy; the built-in one stays in the app as the fallback.

const (
	defaultCatalogURL = "https://raw.githubusercontent.com/wlruscfd/openflux-transports/main/catalog.json"
	catalogLimit      = 256 << 10
	packageLimit      = 4 << 20
	overlayConnectIn  = 45 * time.Second
	overlayMaxFails   = 2
	updateTimeout     = 2 * time.Minute
)

// overlayIDs are the transports this core can run from a package over its
// built-in implementation; packageOnlyIDs are the script-only ones with no
// built-in carrier, and the catalog may list more of both for newer apps.
var overlayIDs = map[string]bool{"mailru": true, "cupsonline": true, "dion": true}
var packageOnlyIDs = map[string]bool{"bitrix": true, "pruffme": true, "bitrix-call": true}

var validIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

type catalogEntry struct {
	ID     string `json:"id"`
	Name   string `json:"name,omitempty"`
	Update string `json:"update"`
}

type catalogFile struct {
	Format     int            `json:"format"`
	Transports []catalogEntry `json:"transports"`
}

type TransportUpdate struct {
	ID      string `json:"id"`
	Name    string `json:"name,omitempty"`
	Custom  bool   `json:"custom,omitempty"`
	From    string `json:"from,omitempty"`
	To      string `json:"to,omitempty"`
	Status  string `json:"status"`
	Code    string `json:"code,omitempty"`
	Notes   string `json:"notes,omitempty"`
	WireBrk bool   `json:"wireBreak,omitempty"`
}

type installedTransport struct {
	ID          string   `json:"id"`
	Name        string   `json:"name,omitempty"`
	Description string   `json:"description,omitempty"`
	Author      string   `json:"author,omitempty"`
	Version     string   `json:"version"`
	Wire        int      `json:"wire,omitempty"`
	Custom      bool     `json:"custom,omitempty"`
	Update      []string `json:"update,omitempty"`
	Pubkey      string   `json:"pubkey,omitempty"`
	Disabled    bool     `json:"disabled,omitempty"`
	HasPrev     bool     `json:"hasPrevious,omitempty"`
	Bad         string   `json:"badVersion,omitempty"`
	Wired       bool     `json:"wired,omitempty"`
}

type sourceMeta struct {
	Custom bool     `json:"custom"`
	Update []string `json:"update,omitempty"`
	Pubkey string   `json:"pubkey,omitempty"`
}

var projectKeyHex = func() string { return script.OfficialKeys()[0] }

func packagePath(dir, id string) string { return filepath.Join(dir, id+".flux") }

func disabledPath(dir, id string) string { return filepath.Join(dir, id+".disabled") }

func failsPath(dir, id string) string { return filepath.Join(dir, id+".fails") }

func badPath(dir, id string) string { return filepath.Join(dir, id+".bad") }

func sourcePath(dir, id string) string { return filepath.Join(dir, id+".source.json") }

func readBad(dir, id string) string {
	raw, _ := os.ReadFile(badPath(dir, id))
	return strings.TrimSpace(string(raw))
}

func readSource(dir, id string) (sourceMeta, bool) {
	raw, err := os.ReadFile(sourcePath(dir, id))
	if err != nil {
		return sourceMeta{}, false
	}
	var m sourceMeta
	if json.Unmarshal(raw, &m) != nil || !m.Custom {
		return sourceMeta{}, false
	}
	return m, true
}

func writeSource(dir, id string, m sourceMeta) error {
	raw, _ := json.Marshal(m)
	return os.WriteFile(sourcePath(dir, id), raw, 0o644)
}

func keyFor(dir, id string) string {
	if m, ok := readSource(dir, id); ok && m.Pubkey != "" {
		return m.Pubkey
	}
	return projectKeyHex()
}

const legacyDionKey = "b38f434eeec13a2eaf7b2660cee05a9dd7b71d2352887e6bf613b76c61c0387e"

func isLegacyDion(path string) bool {
	data, err := os.ReadFile(path)
	return err == nil && fmt.Sprintf("%x", sha256.Sum256(data)) == "c9473431a1a2de962ccd118e79c8c7fa00f9e53909f5017430be7239f206d0bb"
}

func packageKey(path, pin string) string {
	if pin != script.OfficialKeyHex {
		return pin
	}
	id := strings.TrimSuffix(strings.TrimSuffix(filepath.Base(path), ".prev"), ".flux")
	if _, custom := readSource(filepath.Dir(path), id); custom {
		return pin
	}
	if key, err := script.ProjectPackageKey(path, id); err == nil {
		return key
	}
	if id == "dion" && isLegacyDion(path) {
		return legacyDionKey
	}
	return pin
}

func loadPackage(path, keyHex string) (*script.Package, bool) {
	pub, err := script.DecodePublicKeyHex(packageKey(path, keyHex))
	if err != nil {
		return nil, false
	}
	p, err := script.LoadSignedPackage(path, pub)
	if err != nil {
		return nil, false
	}
	return p, true
}

func installedVersion(dir, id string) (string, bool) {
	return versionAt(packagePath(dir, id), keyFor(dir, id))
}

func versionAt(path, keyHex string) (string, bool) {
	p, ok := loadPackage(path, keyHex)
	if !ok {
		return "", false
	}
	return p.Manifest.Version, true
}

func readFails(dir, id string) (version string, n int) {
	raw, err := os.ReadFile(failsPath(dir, id))
	if err != nil {
		return "", 0
	}
	fmt.Sscanf(strings.TrimSpace(string(raw)), "%s %d", &version, &n)
	return version, n
}

type target struct {
	inst   script.Installed
	name   string
	custom bool
}

func installedFor(dir, id, keyHex string, update []string) script.Installed {
	inst := script.Installed{ID: id, Version: "0.0.0", PubkeyHex: keyHex, Update: update}
	if p, ok := loadPackage(packagePath(dir, id), keyHex); ok {
		inst.Version = p.Manifest.Version
		inst.Wire = p.Manifest.EffectiveWire()
	}
	return inst
}

func customTargets(dir string) []target {
	files, _ := filepath.Glob(filepath.Join(dir, "*.source.json"))
	var out []target
	for _, f := range files {
		id := strings.TrimSuffix(filepath.Base(f), ".source.json")
		m, ok := readSource(dir, id)
		if !ok || !validIDRe.MatchString(id) {
			continue
		}
		out = append(out, target{inst: installedFor(dir, id, m.Pubkey, m.Update), name: id, custom: true})
	}
	return out
}

func catalogTargets(ctx context.Context, dir, catalogURL string, skip map[string]bool) ([]target, error) {
	if catalogURL == "" {
		catalogURL = defaultCatalogURL
	}
	raw, err := script.HTTPFetcher(ctx, catalogURL, catalogLimit)
	if err != nil {
		return nil, fmt.Errorf("catalog: %w", err)
	}
	var cat catalogFile
	if json.Unmarshal(raw, &cat) != nil || cat.Format != 1 {
		return nil, fmt.Errorf("catalog: unsupported")
	}
	var out []target
	for _, e := range cat.Transports {
		if !validIDRe.MatchString(e.ID) || skip[e.ID] || !script.SecureURL(e.Update) {
			continue
		}
		name := e.Name
		if name == "" {
			name = e.ID
		}
		out = append(out, target{inst: installedFor(dir, e.ID, projectKeyHex(), []string{e.Update}), name: name})
	}
	return out, nil
}

func allTargets(ctx context.Context, dir, catalogURL string) ([]target, error) {
	customs := customTargets(dir)
	skip := make(map[string]bool, len(customs))
	for _, c := range customs {
		skip[c.inst.ID] = true
	}
	cats, err := catalogTargets(ctx, dir, catalogURL, skip)
	return append(customs, cats...), err
}

func reportOf(t target, rep script.UpdateReport) TransportUpdate {
	return TransportUpdate{ID: t.inst.ID, Name: t.name, Custom: t.custom, From: rep.Current, To: rep.Latest, Status: rep.Status, Code: rep.Code, Notes: rep.Notes, WireBrk: rep.WireBreak}
}

func settleInstall(dir, id string) {
	os.Remove(disabledPath(dir, id))
	os.Remove(failsPath(dir, id))
}

func applyTarget(ctx context.Context, dir, channel string, t target, allowWireBreak, honourBad bool) TransportUpdate {
	check := script.CheckUpdate(ctx, t.inst, channel, script.HTTPFetcher)
	rep := check
	if bad := readBad(dir, t.inst.ID); honourBad && check.Status == script.UpdateAvailable && bad != "" && script.CompareVersions(check.Latest, bad) <= 0 {
		rep.Status, rep.Code = "skipped", "rolled_back_version"
	} else {
		rep = script.ApplyUpdate(ctx, t.inst, channel, dir, allowWireBreak, script.HTTPFetcher)
	}
	if rep.Status == script.UpdateInstalled {
		settleInstall(dir, t.inst.ID)
		if !honourBad {
			os.Remove(badPath(dir, t.inst.ID))
		}
	}
	return reportOf(t, rep)
}

func encode(v interface{}) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// TransportsCheck looks for newer packages without installing anything.
func TransportsCheck(dir, catalogURL, channel string) string {
	if dir == "" {
		return `{"error":"no directory"}`
	}
	ctx, cancel := context.WithTimeout(context.Background(), updateTimeout)
	defer cancel()
	targets, err := allTargets(ctx, dir, catalogURL)
	if err != nil && len(targets) == 0 {
		return jsonErr(err)
	}
	out := []TransportUpdate{}
	if err != nil {
		out = append(out, TransportUpdate{ID: "catalog", Status: "error", Code: script.CodeFetchFailed})
	}
	for _, t := range targets {
		out = append(out, reportOf(t, script.CheckUpdate(ctx, t.inst, channel, script.HTTPFetcher)))
	}
	return encode(out)
}

// TransportsUpdate installs every newer package that its source signed with the pinned key offers and that keeps the wire format. It returns a JSON array of results; a failure of one package does not stop the others.
func TransportsUpdate(dir, catalogURL, channel string) string {
	if dir == "" {
		return `{"error":"no directory"}`
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return jsonErr(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), updateTimeout)
	defer cancel()
	targets, err := allTargets(ctx, dir, catalogURL)
	if err != nil && len(targets) == 0 {
		return jsonErr(err)
	}
	out := []TransportUpdate{}
	if err != nil {
		out = append(out, TransportUpdate{ID: "catalog", Status: "error", Code: script.CodeFetchFailed})
	}
	for _, t := range targets {
		out = append(out, applyTarget(ctx, dir, channel, t, false, true))
	}
	return encode(out)
}

// TransportsUpdateOne is the user's explicit update of one transport: a version they rolled back from is offered again, and a wire break goes through when allowWireBreak says so.
func TransportsUpdateOne(dir, id, catalogURL, channel string, allowWireBreak bool) string {
	if dir == "" || !validIDRe.MatchString(id) {
		return `{"status":"error","code":"usage"}`
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return jsonErr(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), updateTimeout)
	defer cancel()
	targets, err := allTargets(ctx, dir, catalogURL)
	for _, t := range targets {
		if t.inst.ID == id {
			return encode(applyTarget(ctx, dir, channel, t, allowWireBreak, false))
		}
	}
	if err != nil {
		return jsonErr(err)
	}
	return `{"status":"error","code":"no_source"}`
}

// TransportsList describes every package in dir.
func TransportsList(dir string) string {
	out := []installedTransport{}
	files, _ := filepath.Glob(filepath.Join(dir, "*.flux"))
	sort.Strings(files)
	for _, f := range files {
		id := strings.TrimSuffix(filepath.Base(f), ".flux")
		meta, custom := readSource(dir, id)
		key := keyFor(dir, id)
		p, ok := loadPackage(f, key)
		if !ok {
			continue
		}
		_, disabled := os.Stat(disabledPath(dir, id))
		_, prev := os.Stat(f + ".prev")
		item := installedTransport{
			ID: id, Name: p.Manifest.Name, Description: p.Manifest.Description, Author: p.Manifest.Author,
			Version: p.Manifest.Version, Wire: p.Manifest.EffectiveWire(), Custom: custom,
			Disabled: disabled == nil, HasPrev: prev == nil, Bad: readBad(dir, id), Wired: overlayIDs[id],
		}
		if custom {
			item.Update, item.Pubkey = meta.Update, meta.Pubkey
		}
		out = append(out, item)
	}
	return encode(out)
}

// TransportsInstalled lists the packages in dir by id and version.
func TransportsInstalled(dir string) string { return TransportsList(dir) }

// TransportsAddCustom installs a transport from a source of the user's own: an update index (it keeps updating from there) or a direct .flux, both verified under the public key the user trusts for it.
func TransportsAddCustom(dir, source, pubkeyHex, channel string) string {
	fail := func(code string) string { return encode(map[string]string{"status": "error", "code": code}) }
	pubkeyHex = strings.ToLower(strings.ReplaceAll(strings.TrimSpace(pubkeyHex), " ", ""))
	pub, err := script.DecodePublicKeyHex(pubkeyHex)
	if dir == "" || err != nil {
		return fail("bad_pubkey")
	}
	source = strings.TrimSpace(source)
	if !script.SecureURL(source) {
		return fail(script.CodeInsecureURL)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fail(script.CodeInstallFailed)
	}
	ctx, cancel := context.WithTimeout(context.Background(), updateTimeout)
	defer cancel()

	if u, err := url.Parse(source); err == nil && strings.HasSuffix(strings.ToLower(u.Path), ".flux") {
		data, err := script.HTTPFetcher(ctx, source, packageLimit)
		if err != nil {
			return fail(script.CodeFetchFailed)
		}
		pkg, err := script.ReadPackage(data)
		if err != nil {
			return fail(script.CodeBadPackage)
		}
		if pkg.Verify(pub) != nil {
			return fail(script.CodeBadSignature)
		}
		id := pkg.Manifest.EffectiveID()
		if !validIDRe.MatchString(id) {
			return fail(script.CodeIDMismatch)
		}
		if pkg.Manifest.EffectiveAPI() > script.APIVersion {
			return fail(script.CodeNeedsNewerApp)
		}
		if err := script.InstallPackage(dir, id+".flux", data); err != nil {
			return fail(script.CodeInstallFailed)
		}
		writeSource(dir, id, sourceMeta{Custom: true, Pubkey: pubkeyHex})
		settleInstall(dir, id)
		os.Remove(badPath(dir, id))
		return encode(map[string]string{"status": script.UpdateInstalled, "id": id, "version": pkg.Manifest.Version})
	}

	raw, err := script.HTTPFetcher(ctx, source, 256<<10)
	if err != nil {
		return fail(script.CodeFetchFailed)
	}
	var idx script.UpdateIndex
	if json.Unmarshal(raw, &idx) != nil || idx.Format != 1 || !validIDRe.MatchString(idx.ID) {
		return fail(script.CodeBadIndex)
	}
	inst := script.Installed{ID: idx.ID, Version: "0.0.0", PubkeyHex: pubkeyHex, Update: []string{source}}
	rep := script.ApplyUpdate(ctx, inst, channel, dir, true, script.HTTPFetcher)
	if rep.Status != script.UpdateInstalled {
		code := rep.Code
		if code == "" {
			code = rep.Status
		}
		return fail(code)
	}
	writeSource(dir, idx.ID, sourceMeta{Custom: true, Update: []string{source}, Pubkey: pubkeyHex})
	settleInstall(dir, idx.ID)
	os.Remove(badPath(dir, idx.ID))
	return encode(map[string]string{"status": script.UpdateInstalled, "id": idx.ID, "version": rep.Latest})
}

// TransportsRemove deletes a custom transport; one that comes from the catalog is switched off instead, or it would come back at the next update.
func TransportsRemove(dir, id string) string {
	if dir == "" || !validIDRe.MatchString(id) {
		return `{"status":"error","code":"usage"}`
	}
	if _, ok := readSource(dir, id); !ok {
		return `{"status":"error","code":"not_custom"}`
	}
	for _, p := range []string{packagePath(dir, id), packagePath(dir, id) + ".prev", packagePath(dir, id) + ".new", disabledPath(dir, id), failsPath(dir, id), badPath(dir, id), sourcePath(dir, id)} {
		os.Remove(p)
	}
	return `{"status":"removed"}`
}

// TransportsRollback restores the previous package of one transport; without one the transport goes back to the built-in implementation.
func TransportsRollback(dir, id string) string {
	if dir == "" || !validIDRe.MatchString(id) {
		return `{"status":"error","code":"usage"}`
	}
	if v, ok := installedVersion(dir, id); ok {
		os.WriteFile(badPath(dir, id), []byte(v), 0o644)
	}
	rep := script.RollbackPackage(dir, id+".flux", packageKey(packagePath(dir, id)+".prev", keyFor(dir, id)))
	if rep.Status != script.UpdateInstalled {
		os.WriteFile(disabledPath(dir, id), []byte("rolled back"), 0o644)
	}
	return encode(rep)
}

// TransportsSetEnabled switches one dynamic transport off (or on) without removing it.
func TransportsSetEnabled(dir, id string, enabled bool) {
	if dir == "" || !validIDRe.MatchString(id) {
		return
	}
	if enabled {
		os.Remove(disabledPath(dir, id))
		os.Remove(failsPath(dir, id))
		return
	}
	os.WriteFile(disabledPath(dir, id), []byte("off"), 0o644)
}

func TransportsSeedDion(dir string, data []byte, key string) bool {
	if dir == "" || len(data) > packageLimit || key != script.OfficialKeyHex {
		return false
	}
	pub, err := script.DecodePublicKeyHex(key)
	if err != nil {
		return false
	}
	pkg, err := script.ReadPackage(data)
	if err != nil || pkg.Verify(pub) != nil || !script.IsDionModule(pkg.Manifest) {
		return false
	}
	if readBad(dir, "dion") == pkg.Manifest.Version {
		return true
	}
	path := packagePath(dir, "dion")
	source := sourcePath(dir, "dion")
	if _, err := os.Stat(source); !os.IsNotExist(err) {
		m, ok := readSource(dir, "dion")
		if !ok || m.Pubkey != legacyDionKey || len(m.Update) != 0 || !isLegacyDion(path) {
			return true
		}
		if os.Remove(source) != nil {
			return false
		}
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		old, ok := loadPackage(path, key)
		if !ok || !script.IsDionModule(old.Manifest) || script.CompareVersions(pkg.Manifest.Version, old.Manifest.Version) <= 0 {
			return true
		}
	}
	return script.InstallPackage(dir, "dion.flux", data) == nil
}

func openPackage(cfg Config, id string) (*script.ScriptTransport, error) {
	dir := cfg.ScriptsDir
	if dir == "" || !validIDRe.MatchString(id) {
		return nil, fmt.Errorf("transport %q is not installed", id)
	}
	if _, off := os.Stat(disabledPath(dir, id)); off == nil {
		return nil, fmt.Errorf("transport %q is switched off", id)
	}
	pub, err := script.DecodePublicKeyHex(packageKey(packagePath(dir, id), keyFor(dir, id)))
	if err != nil {
		return nil, err
	}
	params := map[string]interface{}{"exit": false}
	if cfg.GuestTokens != "" {
		params["tokens"] = cfg.GuestTokens
	}
	if cfg.SessionJar != "" {
		params["session"] = cfg.SessionJar
	}
	st, err := script.New(id, packagePath(dir, id), pub, cfg.DocURL, params, transport.DefaultConfig())
	if err == nil && id == "dion" && !script.IsDionModule(st.Package().Manifest) {
		return nil, fmt.Errorf("dion requires a DataChannel package")
	}
	return st, err
}

// dionGuestOverlay builds the installed DION guest-mode package: one script for
// guest/1 (the old single profile), or N independent script lanes behind a
// reliable striped transport for guests 2..4. It returns nil when no usable
// package is installed so the caller falls back to the native transport.
func dionGuestOverlay(cfg Config) (transport.Transport, string, error) {
	dir := cfg.ScriptsDir
	if dir == "" || !validIDRe.MatchString("dion") {
		return nil, "", nil
	}
	if _, off := os.Stat(disabledPath(dir, "dion")); off == nil {
		return nil, "", nil
	}
	pub, err := script.DecodePublicKeyHex(packageKey(packagePath(dir, "dion"), keyFor(dir, "dion")))
	if err != nil {
		utils.Debugf("[SCRIPTS] dion: %v", err)
		return nil, "", nil
	}
	opts, err := dion.OptionsFromParams(map[string]interface{}{"guests": cfg.DionGuests})
	if err != nil {
		return nil, "", err
	}
	buildLane := func(lane int) (transport.Transport, error) {
		params := map[string]interface{}{
			"exit":   false,
			"guests": opts.Guests,
			"lane":   lane,
		}
		if cfg.GuestTokens != "" {
			params["tokens"] = cfg.GuestTokens
		}
		if cfg.SessionJar != "" {
			params["session"] = cfg.SessionJar
		}
		st, err := script.New("dion", packagePath(dir, "dion"), pub, cfg.DocURL, params, transport.DefaultConfig())
		if err != nil {
			return nil, err
		}
		if st.Package() == nil || !script.IsDionModule(st.Package().Manifest) {
			return nil, fmt.Errorf("dion requires a DataChannel package")
		}
		return st, nil
	}
	if opts.Guests == 1 {
		st, err := buildLane(1)
		if err != nil {
			utils.Debugf("[SCRIPTS] dion: %v", err)
			return nil, "", nil
		}
		version, _ := installedVersion(dir, "dion")
		return st, version, nil
	}
	lanes := make([]transport.Transport, opts.Guests)
	for lane := 1; lane <= opts.Guests; lane++ {
		st, err := buildLane(lane)
		if err != nil {
			utils.Debugf("[SCRIPTS] dion lane %d: %v", lane, err)
			return nil, "", nil
		}
		lanes[lane-1] = st
	}
	version, _ := installedVersion(dir, "dion")
	stripe := transport.NewStripedTransport(lanes)
	stripe.SetReliableIngress(true)
	return stripe, version, nil
}

// overlayScript opens the installed package for id when it may be used: not switched off, verified, and loadable.
func overlayScript(cfg Config, id string) *script.ScriptTransport {
	st, err := openPackage(cfg, id)
	if err != nil {
		if !os.IsNotExist(err) && !strings.Contains(err.Error(), "switched off") && !strings.Contains(err.Error(), "not installed") {
			utils.Debugf("[SCRIPTS] %s: %v", id, err)
		}
		return nil
	}
	return st
}

// withOverlay builds the transport for id: the installed dynamic package when there is one, with the built-in implementation standing by, otherwise just the built-in one.
func withOverlay(cfg Config, id string, native func() transport.Transport, wrap func(transport.Transport) transport.Transport) transport.Transport {
	st := overlayScript(cfg, id)
	if st == nil {
		return wrap(native())
	}
	version, _ := installedVersion(cfg.ScriptsDir, id)
	utils.Infof("[SCRIPTS] %s %s is used instead of the built-in transport", id, version)
	var fb *transport.FallbackTransport
	fb = transport.NewFallbackTransport(wrap(st), func() transport.Transport { return wrap(native()) }, overlayConnectIn, func(builtinConnected bool) {
		if builtinConnected {
			recordOverlayFailure(cfg.ScriptsDir, id, version)
		}
	})
	return fb
}

// recordOverlayFailure counts a version that did not connect while the built-in one did; after overlayMaxFails the previous package comes back, or the transport reverts to the built-in one.
func recordOverlayFailure(dir, id, version string) {
	v, n := readFails(dir, id)
	if v != version {
		n = 0
	}
	n++
	os.WriteFile(failsPath(dir, id), []byte(fmt.Sprintf("%s %d", version, n)), 0o644)
	utils.Infof("[SCRIPTS] %s %s did not connect while the built-in transport did (%d/%d)", id, version, n, overlayMaxFails)
	if n < overlayMaxFails {
		return
	}
	os.WriteFile(badPath(dir, id), []byte(version), 0o644)
	var rep script.UpdateReport
	if pv, ok := versionAt(packagePath(dir, id)+".prev", keyFor(dir, id)); ok && script.CompareVersions(pv, version) < 0 {
		rep = script.RollbackPackage(dir, id+".flux", packageKey(packagePath(dir, id)+".prev", keyFor(dir, id)))
	}
	if rep.Status != script.UpdateInstalled {
		os.WriteFile(disabledPath(dir, id), []byte(version), 0o644)
		utils.Infof("[SCRIPTS] %s goes back to the built-in transport", id)
	} else {
		utils.Infof("[SCRIPTS] %s rolled back to the previous version", id)
	}
	os.Remove(failsPath(dir, id))
}

// packageOnlyTransport builds the transport for an id this core has no built-in implementation of: the installed dynamic package is the only carrier, so a missing one is an error the user can act on (refresh the transport catalog in the settings).
func packageOnlyTransport(cfg Config, id string) (transport.Transport, error) {
	if cfg.E2EEncryption {
		return nil, fmt.Errorf("the %s transport doesn't support e2e_encryption", id)
	}
	st := overlayScript(cfg, id)
	if st == nil {
		return nil, fmt.Errorf("the %s transport is not installed: refresh the transport catalog in the settings", id)
	}
	return st, nil
}

func jsonErr(err error) string {
	b, _ := json.Marshal(map[string]string{"error": err.Error()})
	return string(b)
}
