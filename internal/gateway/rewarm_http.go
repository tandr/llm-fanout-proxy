package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
)

const rewarmRecordLimit = 256 << 10

func (g *Gateway) serveResponses(w http.ResponseWriter, r *http.Request, up *upstream, payload map[string]json.RawMessage, bodySize int) {
	var handler http.Handler = g.native
	if up != nil {
		handler = up.handler
	}
	if !g.rewarmEnabled(up) {
		handler.ServeHTTP(w, r)
		return
	}
	key, identified, activity := rewarmID(r, up, payload)
	if !identified {
		handler.ServeHTTP(w, r)
		return
	}
	if activity.compacts(payload["input"]) {
		g.rewarm.invalidate(key, activity.rewarmWindow)
		handler.ServeHTTP(w, r)
		return
	}
	if activity.maintenance(payload) {
		g.rewarm.touch(key, activity.rewarmWindow)
		handler.ServeHTTP(w, r)
		return
	}
	var model string
	_ = json.Unmarshal(payload["model"], &model)
	job := g.rewarm.begin(key, g.modelRewarm(up, model), activity.rewarmWindow, nil)
	if job == nil {
		handler.ServeHTTP(w, r)
		return
	}
	defer func() { job.finish(nil) }()
	if bodySize > rewarmBodyLimit || hasJSONValue(payload["previous_response_id"]) || hasJSONValue(payload["conversation"]) {
		handler.ServeHTTP(w, r)
		return
	}

	observer := &rewarmHTTPObserver{ResponseWriter: w}
	handler.ServeHTTP(observer, r)
	if r.Context().Err() == nil && observer.completed() {
		ping := g.rewarmPing(r, up, payload)
		job.finish(ping)
		job = nil
	}
}

type rewarmHTTPObserver struct {
	http.ResponseWriter
	format    string
	record    []byte
	overflow  bool
	event     string
	data      bool
	done      bool
	generated bool
}

func (o *rewarmHTTPObserver) Unwrap() http.ResponseWriter { return o.ResponseWriter }

func (o *rewarmHTTPObserver) WriteHeader(status int) {
	encoding := o.Header().Get("Content-Encoding")
	if status/100 == 2 && (encoding == "" || strings.EqualFold(encoding, "identity")) {
		o.format, _, _ = strings.Cut(o.Header().Get("Content-Type"), ";")
	}
	o.ResponseWriter.WriteHeader(status)
}

func (o *rewarmHTTPObserver) Write(data []byte) (int, error) {
	n, err := o.ResponseWriter.Write(data)
	if err != nil {
		o.format = ""
		o.done = false
		return n, err
	}
	switch o.format {
	case "application/json":
		o.add(data[:n])
	case "text/event-stream":
		for data = data[:n]; len(data) > 0 && !o.done; {
			line, rest, end := bytes.Cut(data, []byte("\n"))
			o.add(line)
			if !end {
				break
			}
			o.eventLine()
			o.record = o.record[:0]
			o.overflow = false
			data = rest
		}
	}
	return n, err
}

func (o *rewarmHTTPObserver) add(data []byte) {
	room := rewarmRecordLimit - len(o.record)
	if len(data) > room {
		o.overflow = true
		data = data[:room]
	}
	o.record = append(o.record, data...)
}

func (o *rewarmHTTPObserver) eventLine() {
	line := bytes.TrimSuffix(o.record, []byte("\r"))
	if len(line) == 0 {
		o.done = o.event == "response.completed" && o.data
		o.event, o.data = "", false
		return
	}
	prefix, value, _ := bytes.Cut(line, []byte(":"))
	switch string(prefix) {
	case "event":
		o.event = string(bytes.TrimSpace(value))
	case "data":
		o.data = o.data || len(bytes.TrimSpace(value)) != 0
		if !o.overflow {
			var event struct {
				Type     string          `json:"type"`
				Item     json.RawMessage `json:"item"`
				Response rewarmOutput    `json:"response"`
			}
			if json.Unmarshal(value, &event) == nil {
				if event.Type != "" {
					o.event = event.Type
				}
				switch o.event {
				case "response.output_item.done":
					o.generated = o.generated || hasJSONValue(event.Item)
				case "response.completed":
					o.generated = o.generated || event.Response.generated()
				}
			}
		}
	}
}

func (o *rewarmHTTPObserver) completed() bool {
	if o.format == "text/event-stream" {
		return o.done && o.generated
	}
	if o.format == "application/json" && !o.overflow {
		var result struct {
			Status string `json:"status"`
			rewarmOutput
		}
		return json.Unmarshal(o.record, &result) == nil && result.Status == "completed" && result.generated()
	}
	return false
}
