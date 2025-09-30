/*
Dining Philosophers — Deadlock-Free Solution using Goroutines and Channels

Each philosopher and fork runs in its own goroutine. Forks are requested via channels.
To avoid deadlock, philosophers with even IDs request the left fork first, while odd IDs request the right fork first.
It will prevent all philosophers from picking up the same fork at the same time, ensuring that no deadlock can occur.

Each philosopher eats exactly 3 times, with THINKING and EATING states logged in terminal output.

*/

package main

import (
	"fmt"
	"sync"
	"time"
)

const numOfForks = 5
const numPhilosophers = 5
const eatCount = 3

type Request struct {
	philosopherId int
	replyChannel  chan bool
}

type WaiterRequest struct {
	philosopherId int
	replyChannel  chan bool
}

type Fork struct {
	isTaken   bool
	requests  chan Request
	release   chan int
	currentId int
}

func philosopher(id int, leftFork, rightFork *Fork, waiterChan chan WaiterRequest, wg *sync.WaitGroup) {
	defer wg.Done() //decrements the waitgroup task counter.

	timesEaten := 0
	var leftChannel chan bool = make(chan bool)
	var rightChannel chan bool = make(chan bool)
	var waiterReply chan bool = make(chan bool)

	for timesEaten < eatCount {
		// Request permission to eat, from the waiter.
		waiterChan <- WaiterRequest{id, waiterReply}
		allowed := <-waiterReply
		if !allowed {
			// Not allowed, think and try again
			fmt.Printf("Philosopher %d is THINKING (waiting for fairness)\n", id)
			time.Sleep(200 * time.Millisecond)
			continue
		}

		success := false
		//If id is even request left fork first, otherwise request right fork first.
		/* This is why the program doesn't deadlock,
		it will prevent all philosophers from picking up the same fork at the same time.
		Thus no circular wait and no deadlocks*/
		if id%2 == 0 { //Even
			//Request left fork
			leftFork.requests <- Request{id, leftChannel}
			if <-leftChannel {
				//We got left fork, now try right fork
				rightFork.requests <- Request{id, rightChannel}
				if <-rightChannel {
					//Success we got both left and right fork
					success = true
				} else {
					//We didn't get right fork, so release left
					leftFork.release <- id
				}
			}
		} else { //Odd
			//Request right fork
			rightFork.requests <- Request{id, rightChannel}
			if <-rightChannel {
				//We got right fork, now try left fork
				leftFork.requests <- Request{id, leftChannel}
				if <-leftChannel {
					//Sucess we got both left and right fork
					success = true
				} else {
					//We didn't get left fork, so release right
					rightFork.release <- id
				}
			}
		}

		//Eat when both forks are present
		if success {
			timesEaten++
			fmt.Printf("Philosopher %d is EATING (%d) \n", id, timesEaten)
			time.Sleep(200 * time.Millisecond)
			rightFork.release <- id
			leftFork.release <- id
		} else {
			//Else we will think
			fmt.Printf("Philosopher %d is THINKING \n", id)
			time.Sleep(200 * time.Millisecond)
		}
	}
	fmt.Printf("Philosopher %d is now done EATING \n", id)
}

// Waiter goroutine to ensure fairness
func waiter(waiterChan chan WaiterRequest, numPhilosophers int) {
	queue := make([]WaiterRequest, 0) //FIFO queue
	eating := make(map[int]bool)
	eatCounts := make(map[int]int)
	for {
		select {
		case req := <-waiterChan: //Did we get a request to eat?
			queue = append(queue, req) //Append it to queue
		default:
			// Serve philosopher with lowest eat count, who is in the request queue
			if len(queue) > 0 {
				minIdx := 0
				minEat := eatCounts[queue[0].philosopherId]
				for i, r := range queue { //Go trough all of the current request...
					if eatCounts[r.philosopherId] < minEat { //...and check who has eaten the least amount of times
						minEat = eatCounts[r.philosopherId]
						minIdx = i //Get the index of that philosopher
					}
				}
				req := queue[minIdx]
				queue = append(queue[:minIdx], queue[minIdx+1:]...)
				if !eating[req.philosopherId] { //Is the philosopher currently eating?
					eating[req.philosopherId] = true
					req.replyChannel <- true //Allow the philosopher to eat
					// After a short delay, allow others to eat
					go func(pid int, reply chan bool) {
						time.Sleep(250 * time.Millisecond)
						eating[pid] = false
						eatCounts[pid]++
					}(req.philosopherId, req.replyChannel)
				} else {
					req.replyChannel <- false //Do not allow the philosopher to eat
				}
			} else {
				time.Sleep(10 * time.Millisecond) //No requests
			}
		}
	}
}

func (fork *Fork) fork() {
	for {
		select {
		case req := <-fork.requests:
			if !fork.isTaken { //Is the fork free?
				fork.isTaken = true
				fork.currentId = req.philosopherId //Assign the fork to an philosopher
				req.replyChannel <- true           //Let the philosopher know
			} else {
				// fork is busy, try again later
				req.replyChannel <- false
			}
		case pid := <-fork.release: //Release the fork
			if fork.isTaken && fork.currentId == pid {
				fork.isTaken = false
			}
		}
	}
}

func main() {
	var wg sync.WaitGroup
	forks := make([]*Fork, numOfForks)
	waiterChan := make(chan WaiterRequest)

	// Create waiter goroutine
	go waiter(waiterChan, numPhilosophers)

	// Create forks
	for i := 0; i < numOfForks; i++ {
		forks[i] = &Fork{requests: make(chan Request), release: make(chan int)}
		go forks[i].fork()
	}

	// Create philosophers
	for i := 0; i < numPhilosophers; i++ {
		left := forks[i]
		right := forks[(i+1)%numOfForks]
		wg.Add(1)
		go philosopher(i, left, right, waiterChan, &wg)
	}

	wg.Wait()
}
