package zeroport_test

import (
	"fmt"
	"io"
	"net/http"

	"github.com/tatsuyayamauchi/zeroport"
)

func Example() {
	network := zeroport.NewNetwork(0)
	l, err := network.Listen("api")
	if err != nil {
		panic(err)
	}
	defer l.Close()
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "hello from ", r.Host)
	}))

	client := &http.Client{Transport: &http.Transport{DialContext: network.DialContext}}
	res, err := client.Get("http://api/")
	if err != nil {
		panic(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	fmt.Println(string(body))
	// Output: hello from api
}
