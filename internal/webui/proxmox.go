package webui

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

type Endpoint struct {
	URL       string
	CA        string
	Node      string
	TokenFile string
	TLSName   string
}

type proxmox struct {
	endpoint Endpoint
	token    string
	client   *http.Client
}

type credentials struct {
	User     string
	Ticket   string
	CSRF     string
	apiToken string
}

func connect(p Endpoint) (*proxmox, error) {
	base, err := url.Parse(p.URL)
	if err != nil || base.Scheme != "https" || base.Host == "" || base.User != nil ||
		(base.Path != "" && base.Path != "/") || base.RawQuery != "" || base.Fragment != "" || !name.MatchString(p.Node) {
		return nil, fmt.Errorf("Proxmox endpoint needs an HTTPS origin and valid node name")
	}
	pem, err := os.ReadFile(p.CA)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("invalid Proxmox CA")
	}
	var token string
	if p.TokenFile != "" {
		data, err := os.ReadFile(p.TokenFile)
		if err != nil {
			return nil, err
		}
		token = strings.TrimSpace(string(data))
		if token == "" || strings.ContainsAny(token, "\r\n") {
			return nil, fmt.Errorf("invalid API token file")
		}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: p.TLSName}
	return &proxmox{endpoint: p, token: token, client: &http.Client{
		Timeout: 15 * time.Second, Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (p *proxmox) call(ctx context.Context, auth credentials, method, path string, form url.Values, out any) error {
	endpoint := strings.TrimRight(p.endpoint.URL, "/") + "/api2/json" + path
	request, err := http.NewRequestWithContext(ctx, method, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if auth.Ticket != "" {
		request.AddCookie(&http.Cookie{Name: "PVEAuthCookie", Value: auth.Ticket})
		if method != http.MethodGet {
			request.Header.Set("CSRFPreventionToken", auth.CSRF)
		}
	} else if auth.apiToken != "" {
		request.Header.Set("Authorization", "PVEAPIToken="+auth.apiToken)
	} else if p.token != "" {
		request.Header.Set("Authorization", "PVEAPIToken="+p.token)
	}
	response, err := p.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("Proxmox %s %s returned HTTP %d", method, path, response.StatusCode)
	}
	var envelope struct{ Data json.RawMessage }
	if err := json.NewDecoder(io.LimitReader(response.Body, 2<<20)).Decode(&envelope); err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(envelope.Data, out)
}

func (p *proxmox) login(ctx context.Context, user, password string) (credentials, error) {
	var result struct {
		Username string
		Ticket   string
		CSRF     string `json:"CSRFPreventionToken"`
		NeedTFA  int
	}
	err := p.call(ctx, credentials{}, http.MethodPost, "/access/ticket", url.Values{
		"username": {user}, "password": {password},
	}, &result)
	if err != nil {
		return credentials{}, err
	}
	if result.Username != user || !strings.HasPrefix(result.Ticket, "PVE:") ||
		strings.HasPrefix(result.Ticket, "PVE:tfa!") || result.NeedTFA != 0 || result.CSRF == "" {
		return credentials{}, fmt.Errorf("Proxmox did not issue a completed login ticket")
	}
	return credentials{User: result.Username, Ticket: result.Ticket, CSRF: result.CSRF}, nil
}

func (p *proxmox) vm(id int) string {
	return fmt.Sprintf("/nodes/%s/qemu/%d", p.endpoint.Node, id)
}

func (p *proxmox) config(ctx context.Context, auth credentials, id int) (map[string]json.RawMessage, error) {
	var result map[string]json.RawMessage
	err := p.call(ctx, auth, http.MethodGet, p.vm(id)+"/config?current=1", nil, &result)
	return result, err
}

func textValue(raw json.RawMessage) string {
	var value string
	_ = json.Unmarshal(raw, &value)
	return value
}

func (p *proxmox) state(ctx context.Context, auth credentials, id int) (string, error) {
	var result struct{ Status string }
	err := p.call(ctx, auth, http.MethodGet, p.vm(id)+"/status/current", nil, &result)
	if err == nil && result.Status != "running" && result.Status != "stopped" {
		err = fmt.Errorf("unknown VM %d state", id)
	}
	return result.Status, err
}

type proxmoxTaskFailed struct{ exitStatus string }

func (e *proxmoxTaskFailed) Error() string {
	return fmt.Sprintf("Proxmox task failed: %s", e.exitStatus)
}

func (p *proxmox) task(ctx context.Context, auth credentials, path string, form url.Values) error {
	return p.taskWithMethod(ctx, auth, http.MethodPost, path, form)
}

func (p *proxmox) taskWithMethod(ctx context.Context, auth credentials, method, path string, form url.Values) error {
	var upid string
	if err := p.call(ctx, auth, method, path, form, &upid); err != nil {
		return err
	}
	if !strings.HasPrefix(upid, "UPID:"+p.endpoint.Node+":") {
		return fmt.Errorf("unexpected Proxmox task ID")
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		var status struct{ Status, ExitStatus string }
		path := "/nodes/" + p.endpoint.Node + "/tasks/" + url.PathEscape(upid) + "/status"
		if err := p.call(ctx, auth, http.MethodGet, path, nil, &status); err != nil {
			return err
		}
		if status.Status == "stopped" {
			if status.ExitStatus == "OK" {
				return nil
			}
			return &proxmoxTaskFailed{exitStatus: status.ExitStatus}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (p *proxmox) noHA(ctx context.Context, auth credentials, id int) error {
	var acl map[string]map[string]json.RawMessage
	if err := p.call(ctx, auth, http.MethodGet, "/access/permissions?path=%2F", nil, &acl); err != nil {
		return err
	}
	audit, granted := acl["/"]["Sys.Audit"]
	if !granted || (string(audit) != "0" && string(audit) != "1" && string(audit) != "true") {
		return fmt.Errorf("Sys.Audit at / is required to inspect the full HA inventory")
	}
	var resources []struct{ SID string }
	if err := p.call(ctx, auth, http.MethodGet, "/cluster/ha/resources", nil, &resources); err != nil {
		return err
	}
	for _, resource := range resources {
		if resource.SID == fmt.Sprintf("vm:%d", id) {
			return fmt.Errorf("VM %d is managed by Proxmox HA", id)
		}
	}
	return nil
}

func (p *proxmox) noPending(ctx context.Context, auth credentials, id int) error {
	var changes []map[string]json.RawMessage
	if err := p.call(ctx, auth, http.MethodGet, p.vm(id)+"/pending", nil, &changes); err != nil {
		return err
	}
	for _, change := range changes {
		_, pending := change["pending"]
		deletion := string(change["delete"])
		if pending || (deletion != "" && deletion != "false" && deletion != "0" && deletion != "null") {
			return fmt.Errorf("VM %d has pending configuration changes", id)
		}
	}
	return nil
}
