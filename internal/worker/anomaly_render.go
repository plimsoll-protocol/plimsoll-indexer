package worker

import (
	"bytes"
	"fmt"
	"html/template"
	"math/big"
	"strings"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// Rendering of the daily anomaly summary: a subject line, a plain-text body
// and an HTML alternative. Times are UTC and amounts are exact decimal strings
// of the 7-decimal integers the contracts store; nothing passes through a
// float.

const anomalyTimeLayout = "2006-01-02 15:04 UTC"

// AnomalySubject is the summary's subject line.
func AnomalySubject(prefix string, s AnomalySummary) string {
	var what string
	switch n := s.Total(); n {
	case 0:
		what = "no anomalies"
	case 1:
		what = "1 anomaly"
	default:
		what = fmt.Sprintf("%d anomalies", n)
	}
	subject := fmt.Sprintf("%s in the 24h to %s", what, s.End.UTC().Format(anomalyTimeLayout))
	if prefix = strings.TrimSpace(prefix); prefix != "" {
		subject = prefix + " " + subject
	}
	return subject
}

// anomalySection is one heading of the summary and its lines.
type anomalySection struct {
	Title string
	Lines []string
	// More is how many matches the section does not list.
	More int64
}

func (s AnomalySummary) sections() []anomalySection {
	var out []anomalySection
	add := func(title string, lines []string, total int64) {
		if total == 0 {
			return
		}
		out = append(out, anomalySection{
			Title: fmt.Sprintf("%s (%d)", title, total),
			Lines: lines,
			More:  total - int64(len(lines)),
		})
	}

	lines := make([]string, 0, len(s.Shortfalls))
	for _, f := range s.Shortfalls {
		lines = append(lines, fmt.Sprintf("%s: %s covered (%s reserves for %s supply), %s report as of %s",
			assetLabel(f.Code, f.SAC), formatBps(f.Bps), formatStroops(f.Reserves), formatStroops(f.Supply),
			coverage.TierName(f.Tier), f.ReportAsOf.UTC().Format(anomalyTimeLayout)))
	}
	add(fmt.Sprintf("Coverage below %s", formatBps(s.CoverageMinBps)), lines, s.ShortfallsTotal)

	lines = make([]string, 0, len(s.SupplyDrops))
	for _, d := range s.SupplyDrops {
		lines = append(lines, fmt.Sprintf("%s: supply fell %s, from %s to %s at ledger %d (%s, tx %s)",
			assetLabel(d.Code, d.SAC), formatBps(uint32(min(d.DropBps, 10_000))), formatStroops(d.Previous),
			formatStroops(d.Current), d.AtLedger, d.PostedAt.UTC().Format(anomalyTimeLayout), orDash(d.TxHash)))
	}
	add(fmt.Sprintf("Supply drops of %s or more", formatBps(uint32(min(s.SupplyDropBps, 10_000)))), lines, s.SupplyDropsTotal)

	lines = make([]string, 0, len(s.StaleSupplies))
	for _, st := range s.StaleSupplies {
		if st.LastPostedAt == nil {
			lines = append(lines, fmt.Sprintf("%s: no supply snapshot has been posted", assetLabel(st.Code, st.SAC)))
			continue
		}
		lines = append(lines, fmt.Sprintf("%s: last supply snapshot posted %s (ledger %d)",
			assetLabel(st.Code, st.SAC), st.LastPostedAt.UTC().Format(anomalyTimeLayout), derefU32(st.LastLedger)))
	}
	add(fmt.Sprintf("Supply not posted for %s", formatAge(s.StaleSupplyAfter)), lines, s.StaleSuppliesTotal)

	lines = make([]string, 0, len(s.DocChecks))
	for _, f := range s.DocChecks {
		lines = append(lines, fmt.Sprintf("%s: %s report by %s, document %s: %s (posted %s)",
			assetLabel(f.Code, f.SAC), coverage.TierName(f.Tier), f.Reporter, f.Result, f.DocURI,
			f.PostedAt.UTC().Format(anomalyTimeLayout)))
	}
	add("Reserve documents that failed verification", lines, s.DocChecksTotal)

	lines = make([]string, 0, len(s.Disputes))
	for _, d := range s.Disputes {
		line := fmt.Sprintf("%s: report as of %s by %s disputed by %s (%s, opened %s)",
			assetLabel(d.Code, d.SAC), d.ReportAsOf.UTC().Format(anomalyTimeLayout), d.Reporter, d.Disputer,
			d.Status, d.OpenedAt.UTC().Format(anomalyTimeLayout))
		if d.HoldUntilLedger > 0 {
			line += fmt.Sprintf(", held until ledger %d", d.HoldUntilLedger)
		}
		lines = append(lines, line)
	}
	add("Disputes opened", lines, s.DisputesTotal)

	lines = make([]string, 0, len(s.Freezes))
	for _, f := range s.Freezes {
		line := fmt.Sprintf("%s: frozen at ledger %d (%s)", assetLabel(f.Code, f.SAC), f.FrozenLedger,
			f.FrozenAt.UTC().Format(anomalyTimeLayout))
		if f.Reason != nil && *f.Reason != "" {
			line += ": " + *f.Reason
		}
		if f.Successor != nil {
			line += ", successor " + *f.Successor
		}
		lines = append(lines, line)
	}
	add("Assets frozen", lines, s.FreezesTotal)

	lines = make([]string, 0, len(s.DeadLetters))
	for _, d := range s.DeadLetters {
		lines = append(lines, fmt.Sprintf("webhook %d (%s): %d deliveries dead-lettered, last at %s: %s",
			d.WebhookID, d.URL, d.Count, d.LastFailedAt.UTC().Format(anomalyTimeLayout), oneLine(d.LastError)))
	}
	add("Webhook deliveries given up on", lines, s.DeadLettersTotal)
	return out
}

// RenderAnomalyText is the plain-text body.
func RenderAnomalyText(s AnomalySummary) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Plimsoll indexer anomaly summary\n%s to %s\n\n",
		s.Start.UTC().Format(anomalyTimeLayout), s.End.UTC().Format(anomalyTimeLayout))
	sections := s.sections()
	if len(sections) == 0 {
		b.WriteString("No anomalies were detected in this window.\n")
		return b.String()
	}
	for _, sec := range sections {
		b.WriteString(sec.Title)
		b.WriteString("\n")
		for _, line := range sec.Lines {
			b.WriteString("  - ")
			b.WriteString(line)
			b.WriteString("\n")
		}
		if sec.More > 0 {
			fmt.Fprintf(&b, "  … and %d more\n", sec.More)
		}
		b.WriteString("\n")
	}
	return b.String()
}

var anomalyHTML = template.Must(template.New("anomalies").Parse(`<!DOCTYPE html>
<html><body style="font-family: sans-serif; font-size: 14px; color: #1f2328;">
<h2 style="margin-bottom: 4px;">Plimsoll indexer anomaly summary</h2>
<p style="margin-top: 0; color: #59636e;">{{.Start}} to {{.End}}</p>
{{- if not .Sections}}
<p>No anomalies were detected in this window.</p>
{{- end}}
{{- range .Sections}}
<h3 style="margin-bottom: 4px;">{{.Title}}</h3>
<ul style="margin-top: 0;">
{{- range .Lines}}
<li>{{.}}</li>
{{- end}}
{{- if gt .More 0}}
<li><em>… and {{.More}} more</em></li>
{{- end}}
</ul>
{{- end}}
</body></html>
`))

// RenderAnomalyHTML is the HTML alternative. Every value is escaped.
func RenderAnomalyHTML(s AnomalySummary) (string, error) {
	var b bytes.Buffer
	err := anomalyHTML.Execute(&b, struct {
		Start, End string
		Sections   []anomalySection
	}{
		Start:    s.Start.UTC().Format(anomalyTimeLayout),
		End:      s.End.UTC().Format(anomalyTimeLayout),
		Sections: s.sections(),
	})
	if err != nil {
		return "", fmt.Errorf("render anomaly summary: %w", err)
	}
	return b.String(), nil
}

// stroopsPerUnit is 10^7: Stellar amounts carry seven decimals.
var stroopsPerUnit = big.NewInt(10_000_000)

// formatStroops writes a 7-decimal integer amount as a decimal string with
// trailing zeros removed: 12345000000 is "1234.5".
func formatStroops(n *big.Int) string {
	if n == nil {
		return "-"
	}
	abs := new(big.Int).Abs(n)
	whole, frac := new(big.Int).QuoRem(abs, stroopsPerUnit, new(big.Int))
	out := whole.String()
	if frac.Sign() != 0 {
		out += "." + strings.TrimRight(fmt.Sprintf("%07s", frac.String()), "0")
	}
	if n.Sign() < 0 {
		out = "-" + out
	}
	return out
}

// formatBps writes basis points as a percentage with two decimals.
func formatBps(bps uint32) string {
	return fmt.Sprintf("%d.%02d%%", bps/100, bps%100)
}

func formatAge(d time.Duration) string {
	if d%(24*time.Hour) == 0 {
		days := int(d / (24 * time.Hour))
		if days == 1 {
			return "24 hours"
		}
		return fmt.Sprintf("%d days", days)
	}
	return d.String()
}

func assetLabel(code, sac string) string {
	if code == "" {
		return sac
	}
	return code + " (" + sac + ")"
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func derefU32(p *uint32) uint32 {
	if p == nil {
		return 0
	}
	return *p
}

// oneLine keeps a stored error to one short line in the summary.
func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 200 {
		s = s[:200] + "…"
	}
	return s
}
