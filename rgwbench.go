package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	pathpkg "path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/urfave/cli/v2"
)

var version string = "1.0.0"

const maxUploadSize int64 = 100 * 1000 * 1000

type Msg struct {
	Ops      string  // upload, download, delete
	Url      string  // url of http request
	Size     int64   // file size
	Duration float64 // during of a request from start to finish, in seconds
	Code     int     // http status code, we use 0 for an unfinished request
	Note     string
	Error    string
}

type Stat struct {
	Speed float64 // average thread speed, B/s
	Error int64   // Errors count
}

type Report struct {
	Time      string  `json:"time"`      // test time
	Endpoint  string  `json:"endpoint"`  // test site url
	Test      string  `json:"test"`      // upload, download
	Size      int64   `json:"size"`      // file size
	Number    int64   `json:"number"`    // number of test files
	Thread    int     `json:"thread"`    // thread number
	Speed     float64 `json:"speed"`     // average thread speed, B/s
	Bandwidth float64 `json:"bandwidth"` // total bandwidth, it's Speed * thread
	Error     int64   `json:"error"`     // Errors count
}

// Get value from cli global flags
var rgwlog string
var endpoint string
var token string

var tr *http.Transport
var client *http.Client

var results chan Msg
var files chan string
var stats chan Stat
var wg sync.WaitGroup

// test "file" in memory to be uploaded
var memfile []byte

func init() {
	// Create transport for http keep-alive, per my test we don't have to do this.
	tr = &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          1000,
		MaxIdleConnsPerHost:   1000,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	// Create a http client, can be reused by concurrent go routine
	client = &http.Client{Transport: tr}

	// Create a channel to pass test statistics
	stats = make(chan Stat, 1)

	// Create a channel to pass request results
	results = make(chan Msg, 1000)

	// Create a channel to pass file names to be processed
	files = make(chan string, 20000)

}

func requireAuthConfig() error {
	var missing []string
	if endpoint == "" {
		missing = append(missing, "--endpoint or RGW_URL")
	}
	if token == "" {
		missing = append(missing, "--token or RGW_TOKEN")
	}
	if len(missing) != 0 {
		return fmt.Errorf("missing %s", strings.Join(missing, " and "))
	}
	return nil
}

func main() {
	app := cli.NewApp()
	app.Name = "rgwbench"
	app.Usage = "RADOS Gateway benchmark tool"
	app.UsageText = "rgwbench [global options] command [command options]"
	app.Version = version
	app.Description = `Benchmark RGW or Swift-compatible object storage with simple upload, download,
delete, and summary commands.

Authentication:
  rgwbench reads --endpoint/--token or the RGW_URL/RGW_TOKEN environment variables.
  The endpoint should be the full Swift account URL, for example:
  https://example.com:6780/swift/v1/AUTH_project_id

Popular examples:
  rgwbench upload --container rgwbench-test --create --size 20k --number 20000 --thread 100
  rgwbench check --container rgwbench-test
  rgwbench download --container rgwbench-test --thread 32
  rgwbench clean --container rgwbench-test --bulk --remove
  rgwbench auto --format text --output rgwbench-summary.txt`
	app.Compiled = time.Now()
	app.Authors = []*cli.Author{
		&cli.Author{
			Name:  "Tristan Zhang",
			Email: "tristan.zhang@ormuco.com",
		},
	}

	app.Flags = []cli.Flag{
		&cli.StringFlag{
			Name:        "endpoint",
			Usage:       "Swift/RGW account endpoint URL. Can also be set with RGW_URL.",
			EnvVars:     []string{"RGW_URL"},
			Destination: &endpoint,
		},
		&cli.StringFlag{
			Name:        "token",
			Usage:       "Authentication token. Can also be set with RGW_TOKEN.",
			EnvVars:     []string{"RGW_TOKEN"},
			Destination: &token,
		},
		&cli.StringFlag{
			Name:        "log",
			Usage:       "Path to the detailed request log.",
			Value:       "rgwbench.log",
			EnvVars:     []string{"RGW_LOG"},
			DefaultText: "rgwbench.log",
			Destination: &rgwlog,
		},
	}

	app.Commands = []*cli.Command{
		{
			Name:      "auto",
			Usage:     "Run the built-in upload benchmark matrix",
			UsageText: "rgwbench auto [--format json|text] [--output file] [--prefix name] [--rate percent]",
			Description: `Runs upload tests across a fixed matrix of file sizes and worker counts.
For each file size, rgwbench creates or reuses a container named prefix-size.

Examples:
  rgwbench auto --format text
  rgwbench auto --format json --output rgwbench-report.json
  rgwbench auto --prefix rgwbench-lab --rate 2.5`,

			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:  "format",
					Usage: "Summary output format: json or text.",
					Value: "json",
				},
				&cli.StringFlag{
					Name:  "output",
					Usage: "Write the final report to this file. Prints to stdout when omitted.",
					Value: "",
				},
				&cli.StringFlag{
					Name:  "prefix",
					Usage: "Prefix for benchmark containers. Container names are prefix-size.",
					Value: "rgwbench-test",
				},
				&cli.Float64Flag{
					Name:  "rate",
					Usage: "Error-rate threshold in percent. Results above this print the error rate instead of speed.",
					Value: 5,
				},
			},

			Action: func(c *cli.Context) error {
				format := strings.ToLower(c.String("format"))
				output := c.String("output")
				prefix := c.String("prefix")
				rate := c.Float64("rate")
				if rate < 0 {
					return fmt.Errorf("--rate must be greater than or equal to 0")
				}
				if format != "text" && format != "json" {
					return fmt.Errorf("--format must be json or text")
				}
				if err := requireAuthConfig(); err != nil {
					return err
				}

				// Setup log
				f, err := os.OpenFile(rgwlog, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
				checkErr(err)
				defer f.Close()
				log.SetOutput(f)

				auto(format, output, prefix, rate)
				return nil
			},
		},

		{
			Name:      "upload",
			Usage:     "Upload generated or local files",
			UsageText: "rgwbench upload --container name [--create] [--size size --number n] [--dir path] [--thread n]",
			Description: `Uploads objects into one container.

Without --dir, rgwbench generates in-memory test objects using --size and --number.
With --dir, rgwbench uploads regular files from that directory and ignores --size/--number.

Examples:
  rgwbench upload --container rgwbench-test --create --size 20k --number 20000 --thread 100
  rgwbench upload --container rgwbench-test --create --size 1m --number 1000 --thread 32
  rgwbench upload --container rgwbench-files --create --dir ./payloads --thread 16`,

			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     "container",
					Usage:    "Destination container name.",
					Required: true,
				},
				&cli.BoolFlag{
					Name:  "create",
					Usage: "Create the destination container when it does not already exist.",
					Value: false,
				},
				&cli.IntFlag{
					Name:  "thread",
					Usage: "Number of concurrent upload workers.",
					Value: 1,
				},
				&cli.StringFlag{
					Name:  "dir",
					Usage: "Directory of local files to upload. When set, --size and --number are ignored.",
					Value: "",
				},
				&cli.Int64Flag{
					Name:  "number",
					Usage: "Number of generated objects to upload when --dir is not set.",
					Value: 1,
				},
				&cli.StringFlag{
					Name:  "size",
					Usage: "Generated object size. Supports bytes or suffixes like 20k, 1m, 4MiB. Maximum is 100M.",
					Value: "64000",
				},
				&cli.IntFlag{
					Name:  "time",
					Usage: "Reserved for duration-based tests; current upload runs --number objects.",
					Value: 60,
				},
			},

			Action: func(c *cli.Context) error {
				container := c.String("container")
				create := c.Bool("create")
				directory := c.String("dir")
				sizeText := c.String("size")
				size, err := parseUploadSize(sizeText)
				if err != nil {
					return fmt.Errorf("--size %q: %w", sizeText, err)
				}
				number := c.Int64("number")
				thread := c.Int("thread")
				if thread < 1 {
					return fmt.Errorf("--thread must be greater than 0")
				}
				if number < 1 {
					return fmt.Errorf("--number must be greater than 0")
				}
				if err := requireAuthConfig(); err != nil {
					return err
				}

				// Setup log
				f, err := os.OpenFile(rgwlog, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
				checkErr(err)
				defer f.Close()
				log.SetOutput(f)

				upload(endpoint, token, container, create, directory, size, number, thread)
				return nil
			},
		},

		{
			Name:      "download",
			Usage:     "Download every object in a container",
			UsageText: "rgwbench download --container name [--dir path] [--thread n]",
			Description: `Lists all objects in a container, downloads them with the selected worker count,
and measures throughput. If --dir is omitted, downloaded data is discarded after measuring.

Examples:
  rgwbench download --container rgwbench-test --thread 64
  rgwbench download --container rgwbench-test --dir ./downloads --thread 16`,

			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     "container",
					Usage:    "Container to download from.",
					Required: true,
				},
				&cli.IntFlag{
					Name:  "thread",
					Usage: "Number of concurrent download workers.",
					Value: 1,
				},
				&cli.StringFlag{
					Name:  "dir",
					Usage: "Directory where files are saved. rgwbench creates a subdirectory named after the container.",
					Value: "",
				},
				&cli.IntFlag{
					Name:  "time",
					Usage: "Reserved for duration-based tests; current download processes every listed object.",
					Value: 60,
				},
			},

			Action: func(c *cli.Context) error {
				container := c.String("container")
				directory := c.String("dir")
				thread := c.Int("thread")
				if thread < 1 {
					return fmt.Errorf("--thread must be greater than 0")
				}
				if err := requireAuthConfig(); err != nil {
					return err
				}

				// Setup log
				f, err := os.OpenFile(rgwlog, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
				checkErr(err)
				defer f.Close()
				log.SetOutput(f)

				download(endpoint, token, container, directory, thread)
				return nil
			},
		},

		{
			Name:      "check",
			Usage:     "Show object count and bytes used by a container",
			UsageText: "rgwbench check --container name",
			Description: `Sends a HEAD request for one container and prints the object count and total
bytes reported by RGW.

Example:
  rgwbench check --container rgwbench-test`,

			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     "container",
					Usage:    "Container to inspect.",
					Required: true,
				},
			},

			Action: func(c *cli.Context) error {
				container := c.String("container")
				if err := requireAuthConfig(); err != nil {
					return err
				}

				totalObject, totalByte, err := checkContainer(endpoint, token, container)
				if err != nil {
					fmt.Println(err)
				} else {
					fmt.Printf("Container:     %s\n", container)
					fmt.Printf("Total bytes:   %s\n", totalByte)
					fmt.Printf("Total objects: %s\n", totalObject)
				}
				return nil
			},
		},

		{
			Name:      "clean",
			Usage:     "Delete objects from a container",
			UsageText: "rgwbench clean --container name [--bulk] [--batch n] [--thread n] [--remove]",
			Description: `Deletes every object in a container. Use --bulk for RGW bulk-delete requests,
which are usually faster for large containers. Add --remove to delete the empty container afterward.

Examples:
  rgwbench clean --container rgwbench-test --bulk --remove
  rgwbench clean --container rgwbench-test --thread 32
  rgwbench clean --container rgwbench-test --bulk --batch 5000 --remove`,

			Flags: []cli.Flag{
				&cli.StringFlag{
					Name:     "container",
					Usage:    "Container whose objects should be deleted.",
					Required: true,
				},
				&cli.BoolFlag{
					Name:  "remove",
					Usage: "Delete the empty container after cleaning its objects.",
					Value: false,
				},
				&cli.BoolFlag{
					Name:  "bulk",
					Usage: "Use RGW bulk-delete so one request can delete many objects.",
					Value: false,
				},
				&cli.IntFlag{
					Name:  "batch",
					Usage: "Objects per bulk-delete request when --bulk is set.",
					Value: 1000,
				},
				&cli.IntFlag{
					Name:  "thread",
					Usage: "Number of concurrent delete workers. Ignored when --bulk is set.",
					Value: 1,
				},
			},

			Action: func(c *cli.Context) error {
				container := c.String("container")
				remove := c.Bool("remove")
				bulk := c.Bool("bulk")
				batch := c.Int("batch")
				thread := c.Int("thread")
				if thread < 1 {
					return fmt.Errorf("--thread must be greater than 0")
				}
				if batch < 1 {
					return fmt.Errorf("--batch must be greater than 0")
				}
				if err := requireAuthConfig(); err != nil {
					return err
				}

				// Setup log
				f, err := os.OpenFile(rgwlog, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
				checkErr(err)
				defer f.Close()
				log.SetOutput(f)

				clean(endpoint, token, container, remove, bulk, batch, thread)
				return nil
			},
		},
	}

	err := app.Run(os.Args)
	checkErr(err)

	//endpoint := "https://api-acloud.ormuco.com:6780/swift/v1"
}

func upload(endpoint, token, container string, create bool, directory string, size int64, number int64, thread int) {
	// Check if the container exists
	_, _, err := checkContainer(endpoint, token, container)
	if err != nil {
		if create == true {
			if !createContainer(endpoint, token, container) {
				err := fmt.Sprintf("Container %s does not exist and is unable to be created.\n", container)
				fmt.Print(err)
				log.Fatal(err)
			}
		} else {
			err := fmt.Sprintf("Container %s does not exist. Use --create option to create the container.\n", container)
			fmt.Print(err)
			log.Fatal(err)
		}
	}

	fmt.Printf("Container: %s\n", container)
	fmt.Printf("Thread:    %d\n\n", thread)

	// Start feeding names of objects to worker
	if directory == "" {
		// If upload directory is not provided, generate a test file in memory with specific size and upload it
		memfile = make([]byte, size)

		go func() {
			for i := int64(0); i < number; i++ {
				fileName := "testfile_" + strconv.FormatInt(i, 10)
				files <- fileName
			}
			close(files)
		}()

	} else {
		// If upload directory is provided, check if the path is readable
		fileList, err := os.ReadDir(directory)
		checkErr(err)

		// Send all file names to files channel
		go func() {
			for _, file := range fileList {
				if file.IsDir() {
					log.Printf("%s is a directory, ignore.", file.Name())
				} else {
					files <- file.Name()
				}
			}
			close(files)
		}()
	}

	// Start monitor
	go monitor(results)

	// Start workers
	for i := 0; i < thread; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			var src string

			for fileName := range files {
				url := endpoint + "/" + container
				if directory == "" {
					// Here we use a forbidden character for file name, workers will read data from var "mem" if they see "/"
					src = "/"
				} else {
					src = directory + "/" + fileName
				}
				worker("upload", url, token, fileName, src, results)
			}
		}()
	}

	// Close results channel when all worker threads finish, so monitor routine will stop
	wg.Wait()
	time.Sleep(1 * time.Second)
	close(results)
}

func download(endpoint, token, container, directory string, thread int) {
	// If download directory is provided, check and create a subdirectory with the name of container
	if directory != "" {
		fi, err := os.Stat(directory)
		checkErr(err)

		if !fi.Mode().IsDir() {
			log.Fatalf("%s is not a directory", directory)
		}

		directory = pathpkg.Join(directory, container)

		//Here we use MkdirAll, it will return nil if the directory already exists
		err = os.MkdirAll(directory, os.FileMode(0755))
		checkErr(err)
	}

	// Start feeding workers with file names to be processed
	url := endpoint + "/" + container
	go pager(url, token, files)

	// Start monitor
	go monitor(results)

	// Start workers
	for i := 0; i < thread; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for fileName := range files {
				url := endpoint + "/" + container
				worker("download", url, token, fileName, directory, results)
			}
		}()
	}

	// Close results channel when all worker threads finish, so monitor routine will stop
	wg.Wait()
	time.Sleep(1 * time.Second)
	close(results)
}

func clean(endpoint, token, container string, remove, bulk bool, batch, thread int) {
	// create an alias for imported package net/url, for we have a local variable "url"
	urlEncode := url.QueryEscape

	// Check first so a missing container does not fail later as a JSON parse error.
	_, _, err := checkContainer(endpoint, token, container)
	if err != nil {
		fmt.Println(err)
		return
	}

	// Start feeding workers with file names to be processed
	url := endpoint + "/" + container
	go pager(url, token, files)

	// Start monitor
	go monitor(results)

	// Start delete
	if bulk == true {
		// Use bulk-delete, delete multiple objects in one request. Start only one thread
		wg.Add(1)

		go func() {
			defer wg.Done()
			count := 0
			objectList := ""

			for fileName := range files {
				objectList += "/" + urlEncode(container) + "/" + urlEncode(fileName) + "\n"
				count += 1

				// Delete one batch
				if count == batch {
					deleteObjects(endpoint, token, objectList, batch, results)
					count = 0
					objectList = ""
				}
			}
			// Delete the last batch
			deleteObjects(endpoint, token, objectList, batch, results)
		}()
	} else {
		// Delete objects with DELETE method and multiple thread, 1 object per thread.
		for i := 0; i < thread; i++ {
			wg.Add(1)

			go func() {
				defer wg.Done()

				for fileName := range files {
					url := endpoint + "/" + container
					worker("delete", url, token, fileName, "", results)
				}
			}()
		}
	}

	// Close results channel when all worker threads finish, so monitor routine will stop
	wg.Wait()
	time.Sleep(1 * time.Second)
	close(results)

	// Remove the container if --remove is set
	if remove == true {
		// Create request
		url := endpoint + "/" + container
		req, err := http.NewRequest("DELETE", url, nil)
		checkErr(err)

		req.Header.Set("X-Auth-Token", token)

		// Send request
		resp, err := client.Do(req)
		checkErr(err)

		defer resp.Body.Close()

		if resp.StatusCode == 204 {
			fmt.Printf("Container %s is deleted successfully.\n", container)
		} else {
			fmt.Printf("Container %s is not deleted. %s\n", container, resp.Status)
		}
	}
}

func pager(baseURL, token string, ch chan<- string) {
	var resp *http.Response

	// Define a struct of object
	type Obj struct {
		Name string
		Hash string
		Size int
		Time string
	}

	var objects []Obj

	// Page marker
	var marker string

	// Initial query without marker
	baseURL = baseURL + "?format=json"
	var query = baseURL

	// Start an infinit loop to list objects in a container.
	// Break if we get an empty list which means end.

	for {
		req, err := http.NewRequest("GET", query, nil)
		checkErr(err)

		req.Header.Set("X-Auth-Token", token)

		resp, err = client.Do(req)
		checkErr(err)

		if resp.StatusCode == 200 {
			body, err := io.ReadAll(resp.Body)
			checkErr(err)
			resp.Body.Close()

			err = json.Unmarshal(body, &objects)
			if err != nil {
				bodyText := strings.TrimSpace(string(body))
				if len(bodyText) > 200 {
					bodyText = bodyText[:200] + "..."
				}
				fmt.Fprintf(os.Stderr, "Failed to list objects in container: %v\nResponse: %s\n", err, bodyText)
				log.Fatalf("Failed to list objects in container: %v", err)
			}

			if len(objects) != 0 {
				for _, object := range objects {
					ch <- object.Name
				}
			} else {
				break
			}

			// If the return object list is not empty, we use
			// the last object as marker for next page.
			marker = "&marker=" + url.QueryEscape(objects[len(objects)-1].Name)
			query = baseURL + marker

		} else if resp.StatusCode == 404 {
			resp.Body.Close()
			log.Fatalf("Container does not exist. HTTP Status: %s\n", resp.Status)
		} else if resp.StatusCode == 401 {
			resp.Body.Close()
			log.Fatalf("Authentication failed, check token!. HTTP Status: %s\n", resp.Status)
		} else {
			resp.Body.Close()
			log.Fatalf("Unexpected http code: %s\n", resp.Status)
		}
	}

	close(ch)
}

func worker(operation, baseURL, token, name, path string, results chan<- Msg) {
	var size int64
	var resp *http.Response
	var code int      // Msg.Code
	var note string   // Msg.Note
	var errStr string // Msg.Error

	url := baseURL + "/" + name

	start := time.Now()
	results <- Msg{operation, url, 0, 0, 0, "", ""}

	sendResult := func() {
		secs := time.Since(start).Seconds()
		results <- Msg{operation, url, size, secs, code, note, errStr}
	}

	fail := func(err error) {
		code = -1
		size = 0
		errStr = err.Error()
		sendResult()
	}

	switch operation {
	case "upload":
		var data io.Reader

		// Open the file to be uploaded
		// File name "/" means the file we want to upload is a file in memory, "memfile"
		// It's a byte slice. We create a bytes.Reader with it and assign it to io.Reader (data)
		if path == "/" {
			data = bytes.NewReader(memfile)
			size = int64(len(memfile))
		} else {
			file, err := os.Open(path)
			if err != nil {
				fail(err)
				return
			}
			defer file.Close()
			data = file

			//Get file size
			fi, err := file.Stat()
			if err != nil {
				fail(err)
				return
			}
			size = fi.Size()
		}

		// Create request
		req, err := http.NewRequest("PUT", url, data)
		if err != nil {
			fail(err)
			return
		}
		req.Header.Set("X-Auth-Token", token)

		// Send request to server. If we see a transport error, set code to -1.
		resp, err = client.Do(req)
		if err == nil {
			defer resp.Body.Close()
			code = resp.StatusCode
			if code != 201 {
				errStr = resp.Status
			}
			_, err = io.Copy(io.Discard, resp.Body)
			if err != nil && errStr == "" {
				errStr = err.Error()
			}
		} else {
			errStr = err.Error()
			code = -1
		}

	case "download":
		// Create request
		req, err := http.NewRequest("GET", url, nil)
		if err != nil {
			fail(err)
			return
		}
		req.Header.Set("X-Auth-Token", token)

		// Send request to server. If we see a transport error, set code to -1.
		resp, err = client.Do(req)
		if err == nil {
			defer resp.Body.Close()
			code = resp.StatusCode
			if code != 200 {
				errStr = resp.Status
				io.Copy(io.Discard, resp.Body)
				break
			}

			// resp.ContentLength is unknown in download test with radowgateway, get size from io.Copy
			//size = resp.ContentLength

			if path == "" {
				size, err = io.Copy(io.Discard, resp.Body)
			} else {
				filePath := pathpkg.Join(path, name)
				out, err := os.Create(filePath)
				if err != nil {
					fail(err)
					return
				}
				defer out.Close()

				size, err = io.Copy(out, resp.Body)
			}
			if err != nil {
				code = -1
				errStr = err.Error()
			}
		} else {
			code = -1
			size = 0
			errStr = err.Error()
		}

	case "delete":
		// Create request
		req, err := http.NewRequest("DELETE", url, nil)
		if err != nil {
			fail(err)
			return
		}
		req.Header.Set("X-Auth-Token", token)

		// Send request
		resp, err = client.Do(req)
		if err == nil {
			defer resp.Body.Close()
			code = resp.StatusCode
			size = resp.ContentLength
			if size < 0 {
				size = 0
			}
			if code != 204 {
				errStr = resp.Status
			}
			io.Copy(io.Discard, resp.Body)
		} else {
			code = -1
			size = 0
			errStr = err.Error()
		}

	default:
		fail(fmt.Errorf("unsupported operation %q", operation))
		return
	}

	sendResult()
}

func createContainer(endpoint, token, container string) bool {
	// Create request
	url := endpoint + "/" + container
	req, err := http.NewRequest("PUT", url, nil)
	checkErr(err)
	req.Header.Set("X-Auth-Token", token)

	// Send request
	resp, err := client.Do(req)
	checkErr(err)
	defer resp.Body.Close()

	if resp.StatusCode == 201 {
		fmt.Printf("Container %s is created successfully.\n", container)
		return true
	} else {
		fmt.Printf("Container %s is not created. %s\n", container, resp.Status)
		return false
	}
}

func deleteObjects(url, token, list string, batch int, ch chan<- Msg) {
	var resp *http.Response
	if strings.TrimSpace(list) == "" {
		return
	}
	_ = batch

	// Define a struct of response body
	type Body struct {
		Deleted        int             `json:"Number Deleted"`
		NotFound       int             `json:"Number Not Found"`
		ResponseBody   string          `json:"Response Body"`
		ResponseStatus string          `json:"Response Status"`
		Errors         json.RawMessage `json:"Errors"`
	}

	var resCount Body

	start := time.Now()
	data := bytes.NewBufferString(list)

	// Create request
	url = url + "/" + "?format=json&bulk-delete=true"
	ch <- Msg{"delete", url, 0, 0, 0, "", ""}
	req, err := http.NewRequest("POST", url, data)
	if err != nil {
		ch <- Msg{"delete", url, 0, time.Since(start).Seconds(), -1, "", err.Error()}
		return
	}
	req.Header.Set("X-Auth-Token", token)

	// Send request
	resp, err = client.Do(req)
	if err != nil {
		ch <- Msg{"delete", url, 0, time.Since(start).Seconds(), -1, "", err.Error()}
		return
	}
	defer resp.Body.Close()

	secs := time.Since(start).Seconds()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		ch <- Msg{"delete", url, 0, secs, -1, "", err.Error()}
		return
	}

	if err := json.Unmarshal(body, &resCount); err != nil {
		ch <- Msg{"delete", url, 0, secs, -1, "", err.Error()}
		return
	}

	errStr := ""
	if resp.StatusCode >= 300 {
		errStr = resp.Status
	} else if resCount.ResponseStatus != "" && !strings.HasPrefix(resCount.ResponseStatus, "200") {
		errStr = resCount.ResponseStatus
	}

	msg := Msg{"delete", url, 0, secs, resp.StatusCode, "", errStr}
	ch <- msg
}

func parseUploadSize(size string) (int64, error) {
	size = strings.TrimSpace(strings.ToLower(size))
	if size == "" {
		return 0, fmt.Errorf("must not be empty")
	}

	multiplier := int64(1)
	suffixes := []struct {
		suffix     string
		multiplier int64
	}{
		{"gib", 1024 * 1024 * 1024},
		{"gb", 1000 * 1000 * 1000},
		{"gi", 1024 * 1024 * 1024},
		{"g", 1000 * 1000 * 1000},
		{"mib", 1024 * 1024},
		{"mb", 1000 * 1000},
		{"mi", 1024 * 1024},
		{"m", 1000 * 1000},
		{"kib", 1024},
		{"kb", 1000},
		{"ki", 1024},
		{"k", 1000},
		{"b", 1},
	}

	for _, item := range suffixes {
		if strings.HasSuffix(size, item.suffix) {
			multiplier = item.multiplier
			size = strings.TrimSpace(strings.TrimSuffix(size, item.suffix))
			break
		}
	}
	if size == "" {
		return 0, fmt.Errorf("missing number")
	}

	value, err := strconv.ParseFloat(size, 64)
	if err != nil {
		return 0, fmt.Errorf("must be a number optionally followed by b, k, kb, m, or mb")
	}
	bytes := value * float64(multiplier)
	if math.IsNaN(bytes) || math.IsInf(bytes, 0) || bytes <= 0 {
		return 0, fmt.Errorf("must be greater than 0")
	}
	if bytes > float64(maxUploadSize) {
		return 0, fmt.Errorf("must be no more than %d bytes", maxUploadSize)
	}
	if bytes != math.Trunc(bytes) {
		return 0, fmt.Errorf("must resolve to a whole number of bytes")
	}
	return int64(bytes), nil
}

func convert(size float64, b, round bool) (num float64, unit string, str string) {
	var end string
	if b == true {
		end = "b"
	} else {
		end = "B"
	}
	if size >= 1000 && size < 1000*1000 {
		num = size / 1000.0
		unit = "K" + end
	} else if size >= 1000*1000 && size < 1000*1000*1000 {
		num = size / 1000000.0
		unit = "M" + end
	} else if size >= 1000*1000*1000 {
		num = size / 1000000000.0
		unit = "G" + end
	} else {
		num = size
		unit = end
	}
	if round == true {
		str = fmt.Sprintf("%d%s", int64(num), unit)
	} else {
		str = fmt.Sprintf("%.2f%s", num, unit)
	}
	return
}

func renderTable(title string, headers []string, rows [][]string) string {
	widths := make([]int, len(headers))
	for i, header := range headers {
		widths[i] = len(header)
	}
	for _, row := range rows {
		for i, cell := range row {
			if i < len(widths) && len(cell) > widths[i] {
				widths[i] = len(cell)
			}
		}
	}

	var table strings.Builder
	table.WriteString(title)
	table.WriteByte('\n')

	writeRow := func(cells []string) {
		for i := range headers {
			cell := ""
			if i < len(cells) {
				cell = cells[i]
			}
			if i == 0 {
				fmt.Fprintf(&table, "%-*s", widths[i], cell)
			} else {
				fmt.Fprintf(&table, "  %*s", widths[i], cell)
			}
		}
		table.WriteByte('\n')
	}

	writeSeparator := func() {
		for i, width := range widths {
			if i > 0 {
				table.WriteString("  ")
			}
			table.WriteString(strings.Repeat("-", width))
		}
		table.WriteByte('\n')
	}

	writeRow(headers)
	writeSeparator()
	for _, row := range rows {
		writeRow(row)
	}
	return table.String()
}

func checkContainer(url, token, container string) (string, string, error) {
	var totalObjects string
	var totalBytes string
	var errorMsg error

	req, err := http.NewRequest("HEAD", url+"/"+container, nil)
	checkErr(err)
	req.Header.Set("X-Auth-Token", token)

	resp, err := client.Do(req)
	checkErr(err)

	// For HEAD request, response body should be empty.
	// Maybe it is not necessary, but we just read it.
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)

	if resp.StatusCode == 204 {
		totalObjects = resp.Header.Get("X-Container-Object-Count")
		totalBytes = resp.Header.Get("X-Container-Bytes-Used")
		if totalObjects == "" {
			totalObjects = "0"
		}
		if totalBytes == "" {
			totalBytes = "0"
		}
		return totalObjects, totalBytes, nil
	} else if resp.StatusCode == 404 {
		errorMsg = fmt.Errorf("Container %s does not exist.\n", container)
	} else if resp.StatusCode == 401 {
		fmt.Printf("Failed to check container status. Server said: \"%s\". Is token correct?\n", resp.Status)
		log.Fatalf("Failed to check container status. Server said: \"%s\". Is token correct?\n", resp.Status)
	} else {
		fmt.Printf("Failed to check container status. Unexpected HTTP response code. %s\n", resp.Status)
		log.Fatalf("Failed to check container status. Unexpected HTTP response code. %s\n", resp.Status)
	}
	return "0", "0", errorMsg
}

func checkErr(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func monitor(results <-chan Msg) {
	var sizeStr string
	var speedStr string
	var secs float64
	var sent int64
	var recv int64
	var runs int64
	var fail int64
	var totalSize int64
	var totalSizeStr string
	var totalThreadSecs float64
	var avgSpeed float64
	var avgSpeedStr string
	var bandwidth float64
	var bandwidthStr string

	fmt.Println("    Request      Finished  Running   Failed       File Size   Thread Speed   Average Speed           Total Speed    Total Size")
	fmt.Println("  ---------    ---------- -------- --------     ----------- -------------- ---------------     ----------------- -------------")

	start := time.Now()
	for r := range results {
		fmt.Printf("\r")
		if r.Code == 0 {
			sent += 1
			//fmt.Printf("  %-8s  %s\n", r.Ops, r.Url)
		} else if r.Error != "" {
			fail += 1
			sizeStr = "N/A"
			speedStr = "N/A"
			if r.Code == -1 {
				log.Printf("  %-8s%6.2fs %3d %10s %12s  Error: %s\n", r.Ops, r.Duration, r.Code, "N/A", "N/A", r.Error)
			} else {
				log.Printf("  %-8s%6.2fs %3d %10s %12s  %s: %s\n", r.Ops, r.Duration, r.Code, "N/A", "N/A", r.Url, r.Error)
			}

		} else {
			recv += 1
			totalSize += r.Size
			totalThreadSecs += r.Duration
			secs = time.Since(start).Seconds()
			if secs > 0 {
				bandwidth = float64(totalSize) / secs
			}
			if totalThreadSecs > 0 {
				avgSpeed = float64(totalSize) / totalThreadSecs
			}

			_, _, totalSizeStr = convert(float64(totalSize), false, false)
			_, _, bandwidthStr = convert(bandwidth, false, false)
			_, _, avgSpeedStr = convert(avgSpeed, false, false)
			_, _, sizeStr = convert(float64(r.Size), false, true)
			if r.Duration > 0 {
				_, _, speedStr = convert(float64(r.Size)/r.Duration, false, false)
			} else {
				speedStr = "N/A"
			}

			log.Printf("  %-8s%6.2fs %3d %10s %12s  %s\n", r.Ops, r.Duration, r.Code, sizeStr, speedStr, r.Url)
		}

		// in progress thread
		runs = sent - recv - fail

		fmt.Printf(" %10s %13d %8d %8d %15s %14s %15s %21s %13s", r.Ops, recv, runs, fail, sizeStr, speedStr, avgSpeedStr, bandwidthStr, totalSizeStr)
	}

	fmt.Printf("\n\n")

	// Send statistics to Stat channel
	stat := Stat{avgSpeed, fail}
	stats <- stat
}

func auto(format, output, prefix string, rate float64) {
	// test file number
	var number int64

	// Report list, every item is a test result of a thread and file size combination
	var reports []Report

	// Create array of test file size and thread
	threadList := [...]int{1, 10, 100, 200, 500, 1000}
	sizeList := [...]int64{1000, 4000, 16000, 64000, 128000, 256000, 512000, 1000000}
	var speedMatrix [len(threadList)][len(sizeList)]string
	var bandwidthMatrix [len(threadList)][len(sizeList)]string

	// Run tests for all thread and size combination
	for i, thread := range threadList {
		for j, size := range sizeList {
			// Recreate a channel to pass request results
			results = make(chan Msg, 1000)
			// Rereate a channel to pass file names to be processed
			files = make(chan string, 20000)

			// Create a container for specific file size
			container := prefix + "-" + strconv.FormatInt(size, 10)

			switch {
			case thread <= 10:
				number = int64(thread) * 20
			case thread > 10 && thread <= 100:
				number = int64(thread) * 10
			case thread > 100:
				if size < 64000 {
					number = int64(thread) * 5
				} else if size >= 64000 && size < 512000 {
					number = int64(thread) * 10
				} else {
					number = int64(thread) * 2
				}
			}

			// Record time and start upload test
			time := fmt.Sprint(time.Now().Format("2006-01-02 15:04:05"))
			upload(endpoint, token, container, true, "", size, number, thread)

			// Get test statistics
			stats := <-stats

			// Calculate error rate

			errRate := float64(stats.Error) / float64(number)

			// Store speed and bandwidth to summary matrix
			_, _, speedStr := convert(stats.Speed, false, false)
			_, _, bandwidthStr := convert(stats.Speed*float64(thread)*8, true, false)

			// If error rate > threshold, we take it as a failed test and print error rate instead of speed/bandwidth
			if errRate > rate/100 {
				speedMatrix[i][j] = fmt.Sprintf("%.2f%%", errRate*100)
				bandwidthMatrix[i][j] = fmt.Sprintf("%.2f%%", errRate*100)
			} else {
				speedMatrix[i][j] = fmt.Sprintf("%s/s", speedStr)
				bandwidthMatrix[i][j] = fmt.Sprintf("%s/s", bandwidthStr)
			}

			// Gererate report of the test finished and append it the reports array
			reports = append(reports, Report{time, endpoint, "upload", size, number, thread, stats.Speed, stats.Speed * float64(thread), stats.Error})
		}
	}

	// Generate and print test summary
	headers := []string{"File Size"}
	for _, t := range threadList {
		headers = append(headers, strconv.Itoa(t))
	}

	var speedRows [][]string
	var bandwidthRows [][]string
	for i, s := range sizeList {
		_, _, sizeStr := convert(float64(s), false, true)
		speedRow := []string{sizeStr}
		bandwidthRow := []string{sizeStr}

		for j := range threadList {
			speedRow = append(speedRow, speedMatrix[j][i])
			bandwidthRow = append(bandwidthRow, bandwidthMatrix[j][i])
		}

		speedRows = append(speedRows, speedRow)
		bandwidthRows = append(bandwidthRows, bandwidthRow)
	}
	summary := renderTable("Average Thread Speed", headers, speedRows) + "\n" +
		renderTable("Total Bandwidth", headers, bandwidthRows)

	// Print information and test summary
	time := fmt.Sprint(time.Now().Format("2006-01-02 15:04:05"))
	fmt.Printf("Time:   %s\n", time)
	fmt.Println("Test:   upload")
	fmt.Println("Client: ")
	fmt.Printf("Server: %s\n", endpoint)
	fmt.Print(summary)
	fmt.Printf(" * %% means error rate. It is displayed when it is higher than %.2f%%\n\n", rate)

	// Generate json report and save to output file
	jsonReport, err := json.MarshalIndent(reports, "", "  ")
	checkErr(err)

	if output != "" {
		var data []byte
		if format == "json" {
			data = jsonReport
		} else if format == "text" {
			data = []byte(summary)
		}

		err := os.WriteFile(output, data, 0644)

		if err != nil {
			fmt.Printf("Failed to save test result to %s\n, use stdin.", output)
			fmt.Println(data)
			log.Fatalln(err)
		}
	}
}
