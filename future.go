// Package future provides a Future type that can be used to
// represent a value that will be available in the future.
package future

import (
	"math"
	"net/rpc"
	"strconv"
	"time"
)

// WeatherDataResult be used in GetWeatherData.
type WeatherDataResult struct {
	Value interface{}
	Err   error
}

// TemperatureRequest represents an RPC request with a station ID
type TemperatureRequest struct {
	StationID string
}

// TemperatureResponse represents an RPC response with the temperature value
type TemperatureResponse struct {
	Temperature float64
}

type Future struct {
	result chan interface{}
}

func NewFuture() *Future {
	return &Future{
		result: make(chan interface{}, 1),
	}
}

func (f *Future) CompleteFuture(res interface{}) {
	f.result <- res
	f.CloseFuture()
}

func (f *Future) GetResult() interface{} {
	return <-f.result
}

func (f *Future) CloseFuture() {
	close(f.result)
}

// Wait waits for the first n futures to return or for the timeout to expire,
// whichever happens first.
func Wait(futures []*Future, n int, timeout time.Duration, filter func(interface{}) bool) ([]interface{}, int) {

	// a list of results after filtering
	results := make([]interface{}, 0, n)
	// keeps track of the number of filtered out futures
	filteredOut := 0
	// a channel to get answers from futures
	completions := make(chan interface{}, len(futures))

	// try to get results from each future concurrently
	for _, fut := range futures {
		go func(f *Future) {
			completions <- f.GetResult()
		}(fut)
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	total := len(futures)
	// number of futures that gave us a response
	seen := 0
	// number of futures that passed the filter
	acc := 0

	// Gather until 1. have n accepted values AND 2. already processed every future
	for acc < n && seen < total {
		select {
		case value := <-completions:
			seen++
			if filter == nil || filter(value) {
				results = append(results, value)
				acc++
			} else {
				filteredOut++
			}
		case <-timer.C:
			return results, filteredOut
		}
	}

	// if we collected n, but there are still futures waiting to be processed
	for seen < total {
		select {
		case value := <-completions:
			seen++
			if filter != nil && !filter(value) {
				filteredOut++
			}
		case <-timer.C:
			return results, filteredOut
		}
	}

	return results, filteredOut
}

// User Defined Function Logic

// GetWeatherData implementation which immediately returns a Future.
func GetWeatherData(client *rpc.Client, id int) *Future {
	f := NewFuture()

	go func() {
		req := TemperatureRequest{StationID: strconv.Itoa(id)}
		var resp TemperatureResponse

		result := WeatherDataResult{
			Value: math.NaN(),
			Err:   nil,
		}

		if err := client.Call("WeatherService.GetTemperature", req, &resp); err != nil {
			result.Err = err
			f.CompleteFuture(result)
			return
		}

		result.Value = resp.Temperature
		f.CompleteFuture(result)
	}()

	return f
}

// heatWaveWarning is the filter function for the received weatherData.
// Should be used to keep only temperatures > 41 degrees Celsius.
func heatWaveWarning(res interface{}) bool {
	data, ok := res.(WeatherDataResult)
	if !ok {
		return false
	}

	temp, ok := data.Value.(float64)
	if !ok {
		return false
	}

	return data.Err == nil && temp > 41
}
