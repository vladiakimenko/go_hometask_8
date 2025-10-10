package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

const (
	CPU     string = "CPU"
	Memory  string = "Memory"
	Network string = "Network"
)

type Metric struct {
	Source string
	Value  float64
	Time   time.Time
}

func generateMetrics(
	source string,
	ch chan<- Metric,
	count int,
	delay time.Duration,
	upperBoundary int,
) {
	defer close(ch)
	for i := range count {
		ch <- Metric{
			Source: source,
			Value:  rand.Float64() * float64(upperBoundary),
			Time:   time.Now(),
		}
		if i < count-1 {
			time.Sleep(delay)
		}
	}
}

func cpuMetrics() <-chan Metric {
	/* 	Генерирует ровно 5 метрик с интервалом 800 миллисекунд между отправками
	   	Source должно быть строго «CPU»
	   	Value должно быть случайным числом от 0 до 100 (процент загрузки)
	   	Time должно быть текущим временем (time.Now()) */
	chanCPU := make(chan Metric)
	go generateMetrics(CPU, chanCPU, 5, 800*time.Millisecond, 100)
	return chanCPU
}

func memoryMetrics() <-chan Metric {
	/* 	Генерирует ровно 5 метрик с интервалом 1200 миллисекунд между отправками
	Source должно быть строго «Memory»
	Value должно быть случайным числом от 0 до 16384 (использование памяти в мегабайтах)
	Time должно быть текущим временем (time.Now()) */
	chanMemory := make(chan Metric)
	go generateMetrics(Memory, chanMemory, 5, 1200*time.Millisecond, 16384)
	return chanMemory
}

func networkMetrics() <-chan Metric {
	/* 	Генерирует ровно 5 метрик с интервалом 1500 миллисекунд между отправками
	Source должно быть строго «Network»
	Value должно быть случайным числом от 0 до 1000 (пропускная способность в мегабитах в секунду)
	Time должно быть текущим временем (time.Now()) */
	chanNetwork := make(chan Metric)
	go generateMetrics(Network, chanNetwork, 5, 1500*time.Millisecond, 1000)
	return chanNetwork

}

func fanIn(channels ...<-chan Metric) <-chan Metric {
	/*  Принимает переменное количество каналов-источников (только для чтения)
	    Создаёт один выходной канал типа chan Metric
	    Для каждого входного канала запускает отдельную горутину
	    Каждая горутина копирует все значения из своего входного канала в общий выходной канал
		Использует sync.WaitGroup для подсчета активных горутин
		После завершения всех горутин закрывает выходной канал
		Возвращает канал только для чтения (<-chan Metric) */
	chanOut := make(chan Metric)
	var wg sync.WaitGroup
	for _, chanIn := range channels {
		wg.Add(1)
		go func(<-chan Metric) {
			defer wg.Done()
			for metric := range chanIn {
				chanOut <- metric
			}
		}(chanIn)
	}
	go func() {
		wg.Wait()
		close(chanOut)
	}()
	return chanOut
}

func main() {
	// Инициализировать генератор случайных чисел: rand.Seed(time.Now().UnixNano()) <- НЕ ТРЕБУЕТСЯ В GO 1.20+
	// Вывести сообщение о запуске системы мониторинга
	fmt.Println("Система мониторинга запущена")
	// Создать три канала, вызвав cpuMetrics(), memoryMetrics(), networkMetrics()
	// Передать все три канала в функцию fanIn
	var channels []<-chan Metric
	for _, monitorFunc := range []func() <-chan Metric{cpuMetrics, memoryMetrics, networkMetrics} {
		channels = append(channels, monitorFunc())
	}
	// Получить объединённый канал от fanIn
	combinedChan := fanIn(channels...)
	// В цикле for metric := range объединённый канал прочитать все метрики
	// Вывести каждую метрику в точном формате: «Источник: [Source], Значение: [Value], Время: [Time]»
	for metric := range combinedChan {
		fmt.Printf("Источник: %s, Значение: %.2f, Время: %s\n", metric.Source, metric.Value, metric.Time.Format("15:04:05.000"))
	}
	// После завершения цикла вывести сообщение о завершении мониторинга
	fmt.Println("Мониторинг завершён")
}
