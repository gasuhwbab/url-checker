package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jung-kurt/gofpdf"
)

type Server struct {
	state *ServerState
	mutex sync.Mutex
	wg    sync.WaitGroup
	done  chan struct{}
}

type ServerState struct {
	Counter  int32
	Requests map[int]Response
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

func (s *Server) HandleChecker(w http.ResponseWriter, r *http.Request) {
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

	s.mutex.Lock()
	id := int(atomic.AddInt32(&s.state.Counter, 1))
	response := Response{
		Id:    id,
		Links: make([]Checked, len(req.Links)),
	}
	s.state.Requests[id] = response
	s.mutex.Unlock()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()

		checked := make([]Checked, len(req.Links))
		for i, url := range req.Links {
			checked[i] = Checked{
				Link:   url,
				Status: s.checkLink(url),
			}
		}
		s.mutex.Lock()
		response.Links = checked
		s.state.Requests[id] = response
		s.mutex.Unlock()

		if err := s.saveState(); err != nil {
			log.Printf("error to save state %v", err)
		}
	}()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int{"id": id})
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

func (s *Server) saveState() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	data, err := json.Marshal(s.state)
	if err != nil {
		return err
	}
	tmp := "state.json.tmp"
	if err := os.WriteFile("state.json.tmp", data, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, "state.json")
}

func (s *Server) autoSave() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := s.saveState(); err != nil {
				log.Printf("error to save state")
			}
		case <-s.done:
			if err := s.saveState(); err != nil {
				log.Printf("error to save final state")
			}
			return
		}
	}
}

func (s *Server) loadState() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	data, err := os.ReadFile("state.json")
	if err != nil {
		if os.IsNotExist(err) {
			s.state = &ServerState{
				Counter:  0,
				Requests: make(map[int]Response),
			}
			return nil
		}
		return err
	}

	var state ServerState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}

	s.state = &state
	return nil
}

func (s *Server) generatePDFReport(ids []int) (*gofpdf.Fpdf, error) {
	pdf := gofpdf.New("P", "mm", "A4", "")
	pdf.AddPage()
	pdf.SetFont("Arial", "B", 16)
	pdf.Cell(40, 10, "URL Status Report")
	pdf.Ln(12)

	pdf.SetFont("Arial", "", 12)

	s.mutex.Lock()
	defer s.mutex.Unlock()

	for _, id := range ids {
		request, exists := s.state.Requests[id]
		if !exists {
			continue
		}

		pdf.SetFont("Arial", "B", 12)
		pdf.Cell(40, 10, fmt.Sprintf("Request ID: %d", id))
		pdf.Ln(8)

		pdf.SetFont("Arial", "B", 10)
		pdf.Cell(100, 8, "URL")
		pdf.Cell(30, 8, "Status")
		pdf.Ln(8)

		pdf.SetFont("Arial", "", 10)
		for _, result := range request.Links {
			url := result.Link
			if len(url) > 60 {
				url = url[:57] + "..."
			}
			pdf.Cell(100, 8, url)
			pdf.Cell(30, 8, result.Status)
			pdf.Ln(8)
		}
		pdf.Ln(5)
	}

	return pdf, nil
}

func (s *Server) waitForShutdown() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	<-sigChan
	log.Println("Shutdown signal received...")

	close(s.done)

	log.Println("Waiting for ongoing tasks to complete...")
	s.wg.Wait()

	log.Println("Server shutdown complete")
}

func (s *Server) HandleReport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	idsParam := r.URL.Query().Get("links_num")
	if idsParam == "" {
		http.Error(w, "missing links_num parameter", http.StatusBadRequest)
		return
	}

	// Парсим IDs
	idStrs := strings.Split(idsParam, ",")
	ids := make([]int, 0, len(idStrs))
	for _, idStr := range idStrs {
		id, err := strconv.Atoi(strings.TrimSpace(idStr))
		if err != nil {
			http.Error(w, "invalid ID format", http.StatusBadRequest)
			return
		}
		ids = append(ids, id)
	}

	// Генерируем PDF
	pdf, err := s.generatePDFReport(ids)
	if err != nil {
		http.Error(w, "Error generating PDF", http.StatusInternalServerError)
		return
	}

	// Отправляем PDF
	w.Header().Set("Content-Type", "application/pdf")
	w.Header().Set("Content-Disposition", "attachment; filename=report.pdf")
	if err := pdf.Output(w); err != nil {
		http.Error(w, "Error sending PDF", http.StatusInternalServerError)
	}
}

func main() {
	s := Server{
		done: make(chan struct{}),
	}
	if err := s.loadState(); err != nil {
		log.Fatalf("error to load state: %v", err)
	}

	go s.autoSave()

	http.HandleFunc("/checker", s.HandleChecker)
	http.HandleFunc("/report", s.HandleReport)

	go func() {
		log.Println("Server started on localhost:8080")
		if err := http.ListenAndServe("localhost:8080", nil); err != nil {
			log.Fatal(err)
		}
	}()

	s.waitForShutdown()
}
