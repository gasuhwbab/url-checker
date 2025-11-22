package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync/atomic"
	"time"
)

type Server struct {
	counter atomic.Int32
}

type Request struct {
	Links []string `json:"links"`
}

type Checked struct {
	Link   string 
	Status string
}

type Response struct {
	Id    int       `json:"links_num"`
	Links []Checked `json:"links"`
}

func (s *Server) Handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method is not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, fmt.Sprintf("error to read request data: %v", err), http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	var req Request
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, fmt.Sprintf("error to unmarshal json: %v", err), http.StatusBadRequest)
		return
	}

	if len(req.Links) == 0 {
		http.Error(w, "no links are sent", http.StatusBadRequest)
	}

	checkedLinks := make([]Checked, len(req.Links))
	for i, link := range req.Links {
		checkedLinks[i] = Checked{
			Link:   link,
			Status: s.checkLink(link),
		}
	}

	response := Response{
		Id:    int(s.counter.Add(1)),
		Links: checkedLinks,
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		http.Error(w, "error to encode response", http.StatusInternalServerError)
		return
	}
}

func (s *Server) checkLink(url string) string {
	cl := http.Client{Timeout: 5 * time.Second}
	resp, err := cl.Get(url)
	if err != nil {
		return "not avaliable"
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 400 {
		return "avaliabale"
	}
	return "not avaliable"
}

func main() {
	s := Server{}
	s.counter.Store(0)
	http.HandleFunc("/checker", s.Handle)

	log.Fatal(http.ListenAndServe("localhost:8080", nil))
}
