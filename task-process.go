package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Job struct {
	Id       int
	Duration int
}
type Result struct {
	JobId    int
	WorkerId int
	Duration int
	Error    string
}

func worker(contxt context.Context, WorkerId int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case <-contxt.Done():
			fmt.Printf("Worker %d stopped: timeout reached\n", WorkerId)
			return

		case job, ok := <-jobs:

			if !ok {
				return
			}

			fmt.Printf(
				"Worker %d started job %d (%d sec)\n",
				WorkerId,
				job.Id,
				job.Duration,
			)
			if rand.Intn(10) < 2 {
				results <- Result{
					JobId:    job.Id,
					WorkerId: WorkerId,
					Duration: job.Duration,
					Error:    "job failed",
				}
				continue
			}
			time.Sleep(time.Duration(job.Duration) * time.Second)
			fmt.Printf(
				"Worker %d finished Job %d\n",
				WorkerId,
				job.Id,
			)
			results <- Result{
				JobId:    job.Id,
				WorkerId: WorkerId,
				Duration: job.Duration,
			}

		}
	}
}
func main() {
	start := time.Now()
	contxt, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rand.Seed(time.Now().UnixNano())
	const totalJobs = 20
	const totalWorkers = 4
	jobs := make(chan Job, totalJobs)
	results := make(chan Result, totalJobs)
	var wg sync.WaitGroup
	for i := 1; i <= totalWorkers; i++ {
		wg.Add(1)
		go worker(contxt, i, jobs, results, &wg)
	}
	for i := 1; i <= totalJobs; i++ {
		job := Job{
			Id:       i,
			Duration: rand.Intn(5) + 1,
		}
		jobs <- job
	}
	close(jobs)
	wg.Wait()
	close(results)
	var processed []Result
	for result := range results {
		processed = append(processed, result)
	}
	elapsed := time.Since(start)

	fmt.Println("\n-----final summary-----")
	fmt.Printf("total jobs processed :%d\n\n", len(processed))
	fmt.Printf("Total execution time:%v\n", elapsed)
	for _, r := range processed {

		if r.Error != "" {
			fmt.Printf(
				"Job %2d failed on Worker %d\n",
				r.JobId,
				r.WorkerId,
			)
			continue
		}

		fmt.Printf(
			"Job %2d processed by Worker %d (%d sec)\n",
			r.JobId,
			r.WorkerId,
			r.Duration,
		)
	}
}
