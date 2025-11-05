package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

func main() {
	// 创建一个缓冲 channel，容量为 10（可以根据需要调整）
	workChan := make(chan int, 10)

	// 用于通知所有消费者停止
	doneChan := make(chan struct{})

	// 生成 5 个生产者
	numProducers := 5
	var wgProducers sync.WaitGroup
	wgProducers.Add(numProducers)

	fmt.Println("Starting producers...")
	for i := 0; i < numProducers; i++ {
		go func(id int) {
			defer wgProducers.Done()
			for j := 0; j < 10; j++ {
				// 模拟生产时间（随机延迟）
				time.Sleep(time.Duration(rand.Intn(50)) * time.Millisecond)
				task := id*100 + j
				workChan <- task
				fmt.Printf("Producer %d produced task %d\n", id, task)
			}
		}(i)
	}

	// 生成 3 个消费者
	numConsumers := 3
	var wgConsumers sync.WaitGroup
	wgConsumers.Add(numConsumers)

	fmt.Println("\nStarting consumers...")
	for i := 0; i < numConsumers; i++ {
		go func(id int) {
			defer wgConsumers.Done()
			for {
				select {
				case work, ok := <-workChan:
					if !ok {
						// channel 已关闭，退出循环
						return
					}
					// 模拟消费时间（随机延迟）
					time.Sleep(time.Duration(rand.Intn(100)) * time.Millisecond)
					fmt.Printf("Consumer %d consumed task %d\n", id, work)
				case <-doneChan:
					// 收到停止信号，退出循环
					return
				}
			}
		}(i)
	}

	// 等待所有生产者完成
	wgProducers.Wait()

	// 关闭工作 channel，通知消费者停止
	close(workChan)

	// 通知消费者停止（可选，这里主要用于演示）
	close(doneChan)

	// 等待所有消费者完成
	wgConsumers.Wait()

	fmt.Println("\nAll tasks completed! Exiting...")
}
