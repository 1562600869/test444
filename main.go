package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"sync"
	"time"
)

type TaskStatus string

const (
	StatusPending TaskStatus = "pending"
	StatusRunning TaskStatus = "running"
	StatusSuccess TaskStatus = "success"
	StatusFailed  TaskStatus = "failed"
	StatusSkipped TaskStatus = "skipped"
)

type Task struct {
	ID           string   `json:"id"`
	Dependencies []string `json:"dependencies"`
	CallbackURL  string   `json:"callback_url"`
	TimeoutSec   int      `json:"timeout_sec"`
}

type TaskResult struct {
	ID        string     `json:"id"`
	Status    TaskStatus `json:"status"`
	DurationMs int64     `json:"duration_ms"`
	Error     string     `json:"error,omitempty"`
}

type Graph struct {
	ID      string                `json:"id"`
	Tasks   map[string]*Task      `json:"tasks"`
	Status  string                `json:"status"`
	Results map[string]TaskResult `json:"results"`
	mu      sync.Mutex
}

type GraphStore struct {
	graphs map[string]*Graph
	mu     sync.RWMutex
}

func NewGraphStore() *GraphStore {
	return &GraphStore{
		graphs: make(map[string]*Graph),
	}
}

func (s *GraphStore) Add(g *Graph) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.graphs[g.ID] = g
}

func (s *GraphStore) Get(id string) (*Graph, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.graphs[id]
	return g, ok
}

var store = NewGraphStore()
var maxConcurrency int

func generateID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

type SubmitRequest struct {
	Tasks []Task `json:"tasks"`
}

func submitGraphHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req SubmitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}

	if len(req.Tasks) == 0 {
		http.Error(w, "no tasks provided", http.StatusBadRequest)
		return
	}

	taskMap := make(map[string]*Task)
	for i := range req.Tasks {
		t := &req.Tasks[i]
		if t.ID == "" {
			http.Error(w, "task id is required", http.StatusBadRequest)
			return
		}
		if t.CallbackURL == "" {
			http.Error(w, "task callback_url is required", http.StatusBadRequest)
			return
		}
		if t.TimeoutSec == 0 {
			t.TimeoutSec = 30
		}
		taskMap[t.ID] = t
	}

	for id, t := range taskMap {
		for _, dep := range t.Dependencies {
			if _, ok := taskMap[dep]; !ok {
				http.Error(w, fmt.Sprintf("task %s depends on non-existent task %s", id, dep), http.StatusBadRequest)
				return
			}
		}
	}

	if cycle := findCycle(taskMap); cycle != nil {
		http.Error(w, fmt.Sprintf("dependency cycle detected: %v", cycle), http.StatusBadRequest)
		return
	}

	graph := &Graph{
		ID:      generateID(),
		Tasks:   taskMap,
		Status:  "running",
		Results: make(map[string]TaskResult),
	}

	for id := range taskMap {
		graph.Results[id] = TaskResult{
			ID:     id,
			Status: StatusPending,
		}
	}

	store.Add(graph)

	var sem chan struct{}
	if maxConcurrency > 0 {
		sem = make(chan struct{}, maxConcurrency)
	}
	go executeGraph(graph, sem)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"id": graph.ID})
}

func findCycle(tasks map[string]*Task) []string {
	inDegree := make(map[string]int)
	children := make(map[string][]string)

	for id := range tasks {
		inDegree[id] = 0
	}
	for id, task := range tasks {
		for _, dep := range task.Dependencies {
			inDegree[id]++
			children[dep] = append(children[dep], id)
		}
	}

	queue := make([]string, 0)
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	processed := 0
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		processed++
		for _, child := range children[id] {
			inDegree[child]--
			if inDegree[child] == 0 {
				queue = append(queue, child)
			}
		}
	}

	if processed == len(tasks) {
		return nil
	}

	visited := make(map[string]bool)
	recStack := make(map[string]bool)
	var cycle []string

	var dfs func(string, []string) bool
	dfs = func(id string, path []string) bool {
		if recStack[id] {
			idx := -1
			for i, p := range path {
				if p == id {
					idx = i
					break
				}
			}
			if idx != -1 {
				cycle = append(cycle, path[idx:]...)
				cycle = append(cycle, id)
			}
			return true
		}
		if visited[id] {
			return false
		}
		visited[id] = true
		recStack[id] = true
		newPath := append(path, id)
		for _, dep := range tasks[id].Dependencies {
			if dfs(dep, newPath) {
				return true
			}
		}
		recStack[id] = false
		return false
	}

	for id := range tasks {
		if !visited[id] {
			if dfs(id, []string{}) {
				return cycle
			}
		}
	}
	return nil
}

func getGraphHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	id := r.URL.Path[len("/graphs/"):]
	if id == "" {
		http.Error(w, "graph id is required", http.StatusBadRequest)
		return
	}

	g, ok := store.Get(id)
	if !ok {
		http.Error(w, "graph not found", http.StatusNotFound)
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	resp := struct {
		ID      string                `json:"id"`
		Status  string                `json:"status"`
		Results map[string]TaskResult `json:"results"`
	}{
		ID:      g.ID,
		Status:  g.Status,
		Results: g.Results,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

type taskUpdate struct {
	taskID     string
	status     TaskStatus
	durationMs int64
	err        string
}

func executeGraph(g *Graph, sem chan struct{}) {
	taskCount := len(g.Tasks)
	completed := make(map[string]bool)
	failed := make(map[string]bool)
	skipped := make(map[string]bool)

	updateCh := make(chan taskUpdate, taskCount)
	doneCh := make(chan struct{})

	go func() {
		for update := range updateCh {
			g.mu.Lock()
			result := g.Results[update.taskID]
			result.Status = update.status
			result.DurationMs = update.durationMs
			if update.err != "" {
				result.Error = update.err
			}
			g.Results[update.taskID] = result
			g.mu.Unlock()
		}
		close(doneCh)
	}()

	var wg sync.WaitGroup
	var mu sync.Mutex
	cond := sync.NewCond(&mu)

	executeTask := func(taskID string) {
		defer wg.Done()
		if sem != nil {
			sem <- struct{}{}
			defer func() { <-sem }()
		}

		updateCh <- taskUpdate{taskID: taskID, status: StatusRunning}

		task := g.Tasks[taskID]
		start := time.Now()

		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(task.TimeoutSec)*time.Second)
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, task.CallbackURL, nil)
		if err != nil {
			updateCh <- taskUpdate{
				taskID:     taskID,
				status:     StatusFailed,
				durationMs: time.Since(start).Milliseconds(),
				err:        err.Error(),
			}
			mu.Lock()
			failed[taskID] = true
			mu.Unlock()
			cond.Broadcast()
			return
		}

		client := &http.Client{}
		resp, err := client.Do(req)
		duration := time.Since(start)

		if err != nil {
			updateCh <- taskUpdate{
				taskID:     taskID,
				status:     StatusFailed,
				durationMs: duration.Milliseconds(),
				err:        err.Error(),
			}
			mu.Lock()
			failed[taskID] = true
			mu.Unlock()
			cond.Broadcast()
			return
		}
		resp.Body.Close()

		status := StatusSuccess
		var errMsg string
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			status = StatusFailed
			errMsg = fmt.Sprintf("callback returned status %d", resp.StatusCode)
		}

		updateCh <- taskUpdate{
			taskID:     taskID,
			status:     status,
			durationMs: duration.Milliseconds(),
			err:        errMsg,
		}

		mu.Lock()
		if status == StatusSuccess {
			completed[taskID] = true
		} else {
			failed[taskID] = true
		}
		mu.Unlock()
		cond.Broadcast()
	}

	skipTask := func(taskID string) {
		defer wg.Done()
		updateCh <- taskUpdate{taskID: taskID, status: StatusSkipped}
		mu.Lock()
		skipped[taskID] = true
		mu.Unlock()
		cond.Broadcast()
	}

	go func() {
		started := make(map[string]bool)

		for {
			mu.Lock()
			for len(completed)+len(failed)+len(skipped) < taskCount {
				readyTasks := make([]string, 0)
				skipTasks := make([]string, 0)

				for id, task := range g.Tasks {
					if started[id] {
						continue
					}

					depsFailed := false
					depsCompleted := true

					for _, dep := range task.Dependencies {
						if failed[dep] || skipped[dep] {
							depsFailed = true
							break
						}
						if !completed[dep] {
							depsCompleted = false
						}
					}

					if depsFailed {
						skipTasks = append(skipTasks, id)
						started[id] = true
					} else if depsCompleted {
						readyTasks = append(readyTasks, id)
						started[id] = true
					}
				}

				if len(readyTasks) == 0 && len(skipTasks) == 0 {
					cond.Wait()
					continue
				}

				for _, id := range readyTasks {
					wg.Add(1)
					go executeTask(id)
				}

				for _, id := range skipTasks {
					wg.Add(1)
					go skipTask(id)
				}
			}
			mu.Unlock()
			break
		}

		wg.Wait()
		close(updateCh)
		<-doneCh

		g.mu.Lock()
		g.Status = "completed"
		g.mu.Unlock()
	}()
}

func main() {
	flag.IntVar(&maxConcurrency, "max-concurrency", 0, "maximum number of concurrent tasks (0 = unlimited)")
	flag.Parse()

	http.HandleFunc("/graphs", submitGraphHandler)
	http.HandleFunc("/graphs/", getGraphHandler)

	if maxConcurrency > 0 {
		fmt.Printf("Server starting on :8080 (max concurrency: %d)\n", maxConcurrency)
	} else {
		fmt.Println("Server starting on :8080 (max concurrency: unlimited)")
	}
	if err := http.ListenAndServe(":8080", nil); err != nil {
		fmt.Printf("Server error: %v\n", err)
	}
}
