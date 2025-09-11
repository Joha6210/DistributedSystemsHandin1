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
	"time"
	"sync"
)

const numOfForks = 5
const numPhilosophers = 5
const eatCount = 3

type Request struct {
	philosopherId int
	replyChannel chan bool
}

type Fork struct {
	isTaken bool
	requests chan Request
	release chan int
	currentId int 
}

func philosopher(id int, leftFork, rightFork *Fork, wg *sync.WaitGroup) {
	defer wg.Done()  //decrements the waitgroup task counter.
	
	timesEaten := 0

	var leftChannel chan bool = make(chan bool)
	var rightChannel chan bool = make(chan bool)

	for timesEaten < eatCount{


		success := false

		//If id is even request left fork first, otherwise request right fork first.
		/* This is why the program doesn't deadlock, 
		it will prevent all philosophers from picking up the same fork at the same time. 
		Thus no circular wait and no deadlocks
		*/
		if id%2 == 0 {    //Even
			//Request left fork
			leftFork.requests <- Request{id, leftChannel}
			if <- leftChannel {
				//We got left fork, now try right fork
				rightFork.requests <- Request{id, rightChannel}
				if <- rightChannel {
					//Sucess we got both left and right fork
					success = true
				}else{
					//We didn't get right fork, so release left
					leftFork.release <- id
				}
			}
		} else { 		  //Odd
			rightFork.requests <- Request{id, rightChannel}
			if <- rightChannel {
				//We got right fork, now try left fork
				leftFork.requests <- Request{id, leftChannel}
				if <- leftChannel {
					//Sucess we got both left and right fork
					success = true
				}else{
					//We didn't get left fork, so release right
					rightFork.release <- id
				}
			}
		}
		
		//Eat when both forks are present
		if success{
			timesEaten++
			fmt.Printf("Philosopher %d is EATING (%d) \n", id, timesEaten)
			time.Sleep(50*time.Millisecond)
			rightFork.release <- id
			leftFork.release <- id
		}else{
			//Else we will think
			fmt.Printf("Philosopher %d is THINKING \n", id)
			time.Sleep(50*time.Millisecond)
		}
	}

	fmt.Printf("Philosopher %d is now done EATING \n", id)
	
}

func (fork *Fork) fork(){
for {
			select {
			case req := <- fork.requests:
				if !fork.isTaken { //Is the fork free?
					fork.isTaken = true
					fork.currentId = req.philosopherId //Assign the fork to an philosopher
					req.replyChannel <- true //Let the philosopher know
				} else {
					// fork is busy, try again later
					req.replyChannel <- false
				}
			case pid := <- fork.release:
				if fork.isTaken && fork.currentId == pid {
					fork.isTaken = false
				}
			}
		}
}

func main() {
	var wg sync.WaitGroup
	forks := make([]*Fork, numOfForks)

	//Create 5 forks
	for i := 0; i < numOfForks; i++ {
		forks[i] = &Fork{requests: make(chan Request), release: make(chan int)}
		go forks[i].fork()
	}

	//Create 5 philosophers
	for i := 0; i < numPhilosophers; i++ {
		left := forks[i]
		right := forks[(i+1)%numOfForks]
		wg.Add(1) //Increment the task counter. 
		go philosopher(i, left, right, &wg)
	}

	wg.Wait() //Will wait until the task counter is zero, eg. wg.done is called in all of the philosophers.

}
