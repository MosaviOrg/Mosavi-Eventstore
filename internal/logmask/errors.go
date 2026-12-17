package logmask

import (
	"errors"
	"net"
	"net/url"
	"regexp"
	"strings"
)

// urlInText matches a URL written into an error text ("scheme://..." up to a space or a quote).
var urlInText = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.\-]*://[^\s"'<>` + "`" + `]+`)

// Error returns the text of err with the parts that must not reach a log removed: every URL in the text (including
// the URL of a *url.Error) is cut to its scheme and host (a DSN or URL may carry credentials in its user info, path or
// query), and the local and remote addresses of a *net.OpError and the server address of a *net.DNSError are replaced
// with "<addr>". Use it for errors from database drivers and network clients. A nil err gives "".
func Error(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	var ue *url.Error
	if errors.As(err, &ue) && ue.URL != "" {
		s = strings.ReplaceAll(s, ue.URL, schemeHost(ue.URL))
	}
	s = urlInText.ReplaceAllStringFunc(s, func(m string) string {
		core := strings.TrimRight(m, ".,;:)]}")
		return schemeHost(core) + m[len(core):]
	})
	var oe *net.OpError
	if errors.As(err, &oe) {
		s = replaceAddr(s, oe.Source)
		s = replaceAddr(s, oe.Addr)
	}
	var de *net.DNSError
	if errors.As(err, &de) && de.Server != "" {
		s = strings.ReplaceAll(s, de.Server, "<addr>")
	}
	return s
}

func replaceAddr(s string, a net.Addr) string {
	if a == nil {
		return s
	}
	as := a.String()
	if as == "" || as == "<nil>" {
		return s
	}
	return strings.ReplaceAll(s, as, "<addr>")
}

func schemeHost(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "<url>"
	}
	return u.Scheme + "://" + u.Host
}
