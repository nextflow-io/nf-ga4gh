// drs-lite: a small GA4GH Data Repository Service (DRS 1.4) server for the
// in-browser demo. Every regular file under a directory is a DRS object; its
// id is its path under that directory (drs://localhost:5000/greetings.txt).
//
//	GET  /ga4gh/drs/v1/service-info
//	GET  /ga4gh/drs/v1/objects/{id}                 the DrsObject
//	GET  /ga4gh/drs/v1/objects/{id}/access/{access} its URL (the second hop)
//	GET  /ga4gh/drs/v1/objects                      every object (not in DRS 1.4: for the demo page)
//	GET  /data/{id}                                 the bytes
//
// Files written under the directory (a publishDir, say) are objects at once.
// Those under controlled/ need a GA4GH Passport (passport.go). The rest need nothing:
// the server is for a machine of one user.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"io/fs"
	"log"
	"mime"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type checksum struct {
	Checksum string `json:"checksum"`
	Type     string `json:"type"`
}

type accessURL struct {
	URL     string   `json:"url"`
	Headers []string `json:"headers,omitempty"`
}

type accessMethod struct {
	Type           string         `json:"type"`
	AccessID       string         `json:"access_id,omitempty"`
	AccessURL      *accessURL     `json:"access_url,omitempty"`
	Authorizations map[string]any `json:"authorizations,omitempty"`
}

type drsObject struct {
	ID            string         `json:"id"`
	Name          string         `json:"name"`
	SelfURI       string         `json:"self_uri"`
	Size          int64          `json:"size"`
	CreatedTime   string         `json:"created_time"`
	UpdatedTime   string         `json:"updated_time"`
	MimeType      string         `json:"mime_type,omitempty"`
	Checksums     []checksum     `json:"checksums"`
	AccessMethods []accessMethod `json:"access_methods"`
}

type server struct {
	root string // absolute
	host string // host:port in drs:// and http:// URLs

	passports *passports

	mu   sync.Mutex
	sums map[string]cached // path -> sha-256, while size and mtime stay the same
}

type cached struct {
	size int64
	mod  time.Time
	sum  string
}

func main() {
	root := flag.String("root", "drs", "directory whose files are the DRS objects")
	addr := flag.String("addr", "localhost:5000", "address to listen on")
	host := flag.String("host", "", "host:port for drs:// and http:// URLs (default: -addr)")
	flag.Parse()

	abs, err := filepath.Abs(*root)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		log.Fatal(err)
	}
	if *host == "" {
		*host = *addr
	}
	s, err := newServer(abs, *host)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("drs-lite: serving %s at drs://%s/", abs, s.host)
	log.Fatal(http.ListenAndServe(*addr, s.routes()))
}

func newServer(root, host string) (*server, error) {
	p, err := newPassports("http://" + host)
	if err != nil {
		return nil, err
	}
	return &server{root: root, host: host, passports: p, sums: map[string]cached{}}, nil
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ga4gh/drs/v1/service-info", s.serviceInfo)
	mux.HandleFunc("GET /ga4gh/drs/v1/objects", s.list)
	mux.HandleFunc("GET /ga4gh/drs/v1/objects/{id...}", s.object)
	mux.HandleFunc("POST /ga4gh/drs/v1/objects/{id...}", s.object)
	mux.HandleFunc("OPTIONS /ga4gh/drs/v1/objects/{id...}", s.options)
	mux.HandleFunc("GET /data/{id...}", s.data)
	mux.HandleFunc("GET /passport", s.passports.handleIssue)
	mux.HandleFunc("GET /.well-known/jwks.json", s.passports.handleKeys)
	return mux
}

// file maps an object id to its file, refusing anything outside the root.
func (s *server) file(id string) (string, os.FileInfo, error) {
	clean := path.Clean("/" + id)[1:]
	if clean == "" || clean != id {
		return "", nil, fs.ErrNotExist
	}
	p := filepath.Join(s.root, filepath.FromSlash(clean))
	info, err := os.Stat(p)
	if err != nil {
		return "", nil, err
	}
	if !info.Mode().IsRegular() {
		return "", nil, fs.ErrNotExist
	}
	return p, info, nil
}

func (s *server) sha256(p string, info os.FileInfo) (string, error) {
	s.mu.Lock()
	c, ok := s.sums[p]
	s.mu.Unlock()
	if ok && c.size == info.Size() && c.mod.Equal(info.ModTime()) {
		return c.sum, nil
	}
	f, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	sum := hex.EncodeToString(h.Sum(nil))
	s.mu.Lock()
	s.sums[p] = cached{info.Size(), info.ModTime(), sum}
	s.mu.Unlock()
	return sum, nil
}

func (s *server) describe(id, p string, info os.FileInfo) (drsObject, error) {
	sum, err := s.sha256(p, info)
	if err != nil {
		return drsObject{}, err
	}
	// Linux keeps no creation time that Go can read portably: use the mtime.
	t := info.ModTime().UTC().Format(time.RFC3339)
	methods := []accessMethod{
		// Two hops: the client asks /access/https for the URL.
		{Type: "https", AccessID: "https"},
		// One hop, for a client on the same file system.
		{Type: "file", AccessURL: &accessURL{URL: "file://" + p}},
	}
	if isControlled(id) { // only through /access/https, which asks for the Passport too
		methods = []accessMethod{{Type: "https", AccessID: "https", Authorizations: s.passports.authorizations(id)}}
	}
	return drsObject{
		ID:            id,
		Name:          path.Base(id),
		SelfURI:       "drs://" + s.host + "/" + id,
		Size:          info.Size(),
		CreatedTime:   t,
		UpdatedTime:   t,
		MimeType:      mime.TypeByExtension(path.Ext(id)),
		Checksums:     []checksum{{sum, "sha-256"}},
		AccessMethods: methods,
	}, nil
}

func (s *server) serviceInfo(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"id":          "io.nextflow.nf-ga4gh.demo.drs",
		"name":        "drs-lite",
		"description": "The nf-ga4gh demo's DRS server: the files under " + s.root,
		"type":        map[string]string{"group": "org.ga4gh", "artifact": "drs", "version": "1.4.0"},
		"organization": map[string]string{
			"name": "nf-ga4gh demo",
			"url":  "https://github.com/nextflow-io/nf-ga4gh",
		},
		"version": "0.1.0",
	})
}

func (s *server) object(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	access := ""
	if i := strings.LastIndex(id, "/access/"); i >= 0 {
		id, access = id[:i], id[i+len("/access/"):]
	}
	p, info, err := s.file(id)
	if err != nil {
		writeError(w, http.StatusNotFound, "no object "+id)
		return
	}
	query := ""
	if isControlled(id) {
		var body struct {
			Passports []string `json:"passports"`
		}
		if r.Method == http.MethodPost {
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
				writeError(w, http.StatusBadRequest, "the request's body is not JSON")
				return
			}
		}
		if status, reason := s.passports.admit(body.Passports); status != http.StatusOK {
			writeError(w, status, reason)
			return
		}
		query = s.passports.signURL(id)
	}
	switch access {
	case "":
		obj, err := s.describe(id, p, info)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, obj)
	case "https":
		writeJSON(w, http.StatusOK, accessURL{URL: "http://" + s.host + "/data/" + id + query})
	default:
		writeError(w, http.StatusNotFound, "no access method "+access+" for "+id)
	}
}

// options says what an object needs, if it needs anything.
func (s *server) options(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, _, err := s.file(id); err != nil {
		writeError(w, http.StatusNotFound, "no object "+id)
	} else if isControlled(id) {
		writeJSON(w, http.StatusOK, s.passports.authorizations(id))
	} else {
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *server) list(w http.ResponseWriter, _ *http.Request) {
	objects := []drsObject{}
	err := filepath.WalkDir(s.root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		rel, err := filepath.Rel(s.root, p)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return nil // gone since the walk saw it
		}
		obj, err := s.describe(filepath.ToSlash(rel), p, info)
		if err == nil {
			objects = append(objects, obj)
		}
		return nil
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].ID < objects[j].ID })
	writeJSON(w, http.StatusOK, map[string]any{"objects": objects})
}

func (s *server) data(w http.ResponseWriter, r *http.Request) {
	p, _, err := s.file(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusNotFound, "no object "+r.PathValue("id"))
		return
	}
	if id := r.PathValue("id"); isControlled(id) && !s.passports.allowsURL(id, r) {
		writeError(w, http.StatusForbidden, "this URL is not valid, or no longer: ask for the object's again")
		return
	}
	http.ServeFile(w, r, p)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

// writeError answers with DRS's Error object.
func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"msg": msg, "status_code": status})
}
