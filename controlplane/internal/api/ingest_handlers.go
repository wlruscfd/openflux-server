package api

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"openflux-control/internal/auth"
	"openflux-control/internal/store"
)

type createKeyRequest struct {
	Label             string     `json:"label"`
	Transport         string     `json:"transport"`
	DocURL            string     `json:"doc_url"`
	DocURLs           []string   `json:"doc_urls"`
	E2EEncryption     bool       `json:"e2e_encryption"`
	TrafficLimitBytes *int64     `json:"traffic_limit_bytes"`
	OwnerRef          string     `json:"owner_ref"`
	ExpiresAt         *time.Time `json:"expires_at"`
	AvitoCookies      string     `json:"avito_cookies"`
}

const transportCupsOnline = "cupsonline"

const transportAvito = "avito"

const defaultTransport = "dion"

var supportedTransports = map[string]bool{
	"mailru": true, "cupsonline": true, "avito": true, "mts": true, "telemost": true,
	"ktalk": true, "dion": true, "ok": true, "bitrix": true, "pruffme": true,
	"bitrix-call": true, "script": true,
}

var obsoleteTransports = map[string]bool{
	"yandex": true, "vyandex": true, "volga": true, "yandex_multistream": true,
	"boards": true, "oneme": true, "max": true, "direct": true,
}

func normalizeTransport(raw string) (string, error) {
	t := strings.TrimSpace(raw)
	if t == "" {
		return defaultTransport, nil
	}
	if obsoleteTransports[t] {
		return "", fmt.Errorf("transport %q is no longer supported", t)
	}
	if !supportedTransports[t] {
		return "", fmt.Errorf("unknown transport type %q", t)
	}
	return t, nil
}

func transportMakesOwnRooms(transport string) bool {
	return transport == transportCupsOnline || transport == transportAvito
}

func transportTakesDocument(transport string) bool { return !transportMakesOwnRooms(transport) }

type createdKey struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	DeepLink string `json:"deep_link,omitempty"`
}

func createKeyHandler(a *App, w http.ResponseWriter, r *http.Request, forcedOwnerRef string) {
	var reqs []createKeyRequest

	var single createKeyRequest
	var batch []createKeyRequest

	body, err := peekJSONShape(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid body")
		return
	}

	if body.isArray {
		if err := readJSON(r, &batch); err != nil {
			writeError(w, http.StatusBadRequest, "invalid body")
			return
		}
		reqs = batch
	} else {
		if err := readJSON(r, &single); err != nil {
			writeError(w, http.StatusBadRequest, "invalid body")
			return
		}
		reqs = []createKeyRequest{single}
	}

	if len(reqs) == 0 {
		writeError(w, http.StatusBadRequest, "at least one key is required")
		return
	}
	if len(reqs) > 200 {
		writeError(w, http.StatusBadRequest, "too many keys in one request (max 200)")
		return
	}

	// Tracks every URL claimed earlier in this batch, since HasEnabledKeyWithAnyDocURL only sees keys already committed - two entries in one bulk import sharing a URL would otherwise both pass the check.
	urlsInBatch := make(map[string]bool, len(reqs))

	avitoJars := make([]string, len(reqs))
	for i := range reqs {
		if reqs[i].Transport != transportAvito {
			continue
		}
		jar, err := normalizeAvitoCookies(reqs[i].AvitoCookies)
		if err != nil {
			writeError(w, http.StatusBadRequest, "avito keys need cookies: "+err.Error())
			return
		}
		avitoJars[i] = jar
	}

	created := make([]createdKey, 0, len(reqs))
	for i, req := range reqs {
		transport, err := normalizeTransport(req.Transport)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		req.Transport = transport
		if len(req.DocURLs) > 0 {
			writeError(w, http.StatusBadRequest, "doc_urls is no longer supported")
			return
		}

		var urls []string
		if !transportTakesDocument(req.Transport) {
			urls = nil
		} else {
			if strings.TrimSpace(req.DocURL) == "" {
				writeError(w, http.StatusBadRequest, "doc_url is required for every key")
				return
			}
			urls = []string{req.DocURL}
		}
		req.DocURLs = nil

		// A new key is enabled immediately, so the doc_url collision check runs at creation time too, and a per-entry set catches a URL duplicated within one entry's own doc_urls list.
		urlSet := make(map[string]bool, len(urls))
		for _, u := range urls {
			if urlsInBatch[u] || urlSet[u] {
				writeError(w, http.StatusConflict, "doc_url is used by more than one key in this request - each key needs its own Yandex Docs document")
				return
			}
			urlSet[u] = true
		}
		for _, u := range urls {
			urlsInBatch[u] = true
		}
		ownerRef := req.OwnerRef
		if forcedOwnerRef != "" {
			ownerRef = forcedOwnerRef
		}

		token, err := auth.GenerateToken("key")
		if err != nil {
			writeInternalError(w, r, "token generation failed", err)
			return
		}
		tokenEnc, err := a.Cipher.Encrypt(token)
		if err != nil {
			writeInternalError(w, r, "token encryption failed", err)
			return
		}

		k, err := a.Store.CreateKeyGuarded(r.Context(), store.CreateKeyParams{
			TokenHash:         a.Hasher.Hash(token),
			TokenEnc:          tokenEnc,
			Label:             req.Label,
			Transport:         req.Transport,
			DocURL:            req.DocURL,
			DocURLs:           req.DocURLs,
			E2EEncryption:     req.E2EEncryption,
			TrafficLimitBytes: req.TrafficLimitBytes,
			OwnerRef:          ownerRef,
			ExpiresAt:         req.ExpiresAt,
		}, urls)
		if err == store.ErrDocURLInUse {
			writeError(w, http.StatusConflict, "doc_url is already used by another enabled key - each key needs its own Yandex Docs document")
			return
		}
		if err != nil {
			writeInternalError(w, r, "create key failed", err)
			return
		}

		if avitoJars[i] != "" {
			enc, err := a.Cipher.Encrypt(avitoJars[i])
			if err == nil {
				err = a.Store.SetKeyCookies(r.Context(), k.ID, enc, "")
			}
			if err != nil {
				_ = a.Store.DeleteKey(r.Context(), k.ID)
				writeInternalError(w, r, "store cookies failed", err)
				return
			}
		}

		if req.Transport == "ok" {
			if k.AssignedNodeID == nil {
				_ = a.Store.DeleteKey(r.Context(), k.ID)
				writeError(w, http.StatusConflict, "ok key has no node to listen for it")
				return
			}
			kk, err := a.Store.SetKeyFinalExit(r.Context(), k.ID, k.AssignedNodeID)
			if err != nil {
				_ = a.Store.DeleteKey(r.Context(), k.ID)
				if err == store.ErrNoFinalExitAddress {
					writeError(w, http.StatusConflict, "the node has no public_address set - set it before creating an ok key")
					return
				}
				writeInternalError(w, r, "allocate ok relay port failed", err)
				return
			}
			k = kk
			if n, err := a.Store.GetNodeByID(r.Context(), *kk.FinalExitNodeID); err == nil && n.PublicAddress != nil && kk.RelayPort != nil {
				req.DocURL = withRelayFragment(req.DocURL, *n.PublicAddress, *kk.RelayPort)
			}
		}

		created = append(created, createdKey{
			ID:       k.ID,
			Token:    token,
			DeepLink: buildDeepLink(a.Config.PublicBaseURL, req.Label, token, req.DocURL, req.DocURLs, req.Transport, req.E2EEncryption),
		})
	}

	if len(created) == 1 {
		writeJSON(w, http.StatusCreated, created[0])
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (a *App) handleIngestKeys(w http.ResponseWriter, r *http.Request) {
	it := ingestTokenFromContext(r.Context())
	if it.Scope != "keys:write" {
		writeError(w, http.StatusForbidden, "ingest token missing keys:write scope")
		return
	}
	createKeyHandler(a, w, r, "")
}
