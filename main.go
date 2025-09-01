package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"avroalign/internal/cast"
	"avroalign/internal/schema"

	"github.com/hamba/avro/v2"
)

var (
	srURL     = flag.String("sr-url", "", "Schema Registry URL (e.g. http://redpanda:8081)")
	subject   = flag.String("subject", "", "Schema Registry subject")
	version   = flag.String("version", "latest", "Schema version (number or 'latest')")
	inlineSch = flag.String("schema", "", "Inline Avro schema JSON (overrides SR)")

	cacheTTL = flag.Duration("cache-ttl", 10*time.Minute, "Schema cache TTL")
	onError  = flag.String("on-error", "fail", "On error: fail|null|drop_field")

	optNumbers = flag.Bool("numbers-from-strings", true, "Coerce numbers from strings")
	optBools   = flag.Bool("booleans-from-strings", true, "Coerce booleans from strings")
	optISOTime = flag.Bool("parse-iso-timestamps", true, "Parse ISO timestamps")
	optEmptyN  = flag.Bool("empty-string-as-null", false, "Treat empty string as null in unions")
)

func main() {
	flag.Parse()

	if *inlineSch == "" && (*srURL == "" || *subject == "") {
		fmt.Fprintln(os.Stderr, "either --schema or (--sr-url AND --subject) must be provided")
		os.Exit(2)
	}

	ldr := schema.New(*inlineSch, *srURL, *subject, *version, *cacheTTL)

	coerceOpts := cast.Options{
		NumbersFromStrings:  *optNumbers,
		BooleansFromStrings: *optBools,
		ParseISOTimestamps:  *optISOTime,
		EmptyStringAsNull:   *optEmptyN,
		OnError:             *onError,
	}

	ctx := context.Background()
	// pre-warm schema once
	if _, err := ldr.Get(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "load schema:", err)
		os.Exit(1)
	}

	r := bufio.NewReader(os.Stdin)
	w := bufio.NewWriter(os.Stdout)
	defer w.Flush()

	dec := json.NewDecoder(r)
	enc := json.NewEncoder(w)

	for {
		var msg any
		if err := dec.Decode(&msg); err != nil {
			if err == io.EOF {
				break
			}
			fmt.Fprintln(os.Stderr, "decode:", err)
			os.Exit(1)
		}
		// get the current schema (possibly from cache)
		var sch avro.Schema
		var err error
		if sch, err = ldr.Get(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "schema:", err)
			os.Exit(1)
		}
		aligned, err := cast.ToSchema(msg, sch, coerceOpts)
		if err != nil {
			fmt.Fprintln(os.Stderr, "coerce:", err)
			os.Exit(1)
		}
		if err := enc.Encode(aligned); err != nil {
			fmt.Fprintln(os.Stderr, "encode:", err)
			os.Exit(1)
		}
	}
}
