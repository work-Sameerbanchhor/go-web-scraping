package main

/*
MoviesHunt Live Search CLI (v6.0 Pure Terminal Edition)
======================================================
Target Site: https://movieshunt.work
Deep Resolvers: abhilinks.site, hubcloud.cx, sportverse.cc

Features:
1. Pure CLI Tool: Zero web server overhead. Pure command-line terminal tool.
2. Concurrent Pure Live Search:
   - WP REST API: https://movieshunt.work/wp-json/wp/v2/posts?search=<query>&_embed=1
   - HTML Search: https://movieshunt.work/?s=<query>
   - Tag Search Loophole: https://movieshunt.work/wp-json/wp/v2/tags?search=<query>
3. Deep Multi-Provider CDN Resolver (-deep / -d):
   - Resolves abhilinks.site archive pages to extract direct CDN download providers (HUBCLOUD, GDFlix, FilePress, G-Drive, VCloud) grouped by quality (480p, 720p, 1080p, 4K).
   - Resolves hubcloud.cx pages to extract direct sportverse.cc generator links.
4. Output Formats: ANSI Color Cards (default), ASCII Table (-table), Pretty JSON (-json), Markdown (-md), CSV (-csv), Compact (-compact).
5. Interactive Terminal REPL Mode (-interactive / -i).

Usage:
  Basic CLI search:
    /data/searchCLI/movieshunt_search -q "Deadpool"

  Deep resolution of direct download servers:
    /data/searchCLI/movieshunt_search -q "Deadpool" -deep

  Formatted JSON output for terminal piping:
    /data/searchCLI/movieshunt_search -q "Deadpool" -deep -json
*/

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"html"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ── CONFIGURATION & CONSTANTS ─────────────────────────────────────────────

const (
	DefaultBaseURL   = "https://movieshunt.work"
	DefaultUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
	HTTPTimeout      = 15 * time.Second
	MaxRetries       = 2
)

// ANSI Color Codes
const (
	ColorReset   = "\033[0m"
	ColorBold    = "\033[1m"
	ColorCyan    = "\033[36m"
	ColorGreen   = "\033[32m"
	ColorYellow  = "\033[33m"
	ColorBlue    = "\033[34m"
	ColorMagenta = "\033[35m"
	ColorRed     = "\033[31m"
	ColorGray    = "\033[90m"
)

// ── REGULAR EXPRESSIONS ───────────────────────────────────────────────────

var (
	reHTMLTag      = regexp.MustCompile(`<[^>]+>`)
	reYear         = regexp.MustCompile(`\b(19\d\d|20\d\d)\b`)
	reBadge        = regexp.MustCompile(`(?i)\b(WEB-DL|BluRay|HDTV|CAMRip|WEBRip|DVDRip|HDRip|DS4K|HQ-HDTC|4K|2160p|1080p|720p|480p)\b`)
	reAbhiAnchor   = regexp.MustCompile(`(?is)<a\s+[^>]*href=["'](https?://abhilinks\.site/archives/(\d+)/?)["'][^>]*>(.*?)</a>`)
	reAbhiURLOnly  = regexp.MustCompile(`(?i)https?://abhilinks\.site/archives/\d+/?`)
	reImageSrc     = regexp.MustCompile(`(?i)<img\s+[^>]*src=["']([^"']+)["']`)
	rePostID       = regexp.MustCompile(`(?i)id=["']post-(\d+)["']`)
	reHrefTitle    = regexp.MustCompile(`(?is)<a\s+[^>]*href=["'](https?://movieshunt\.work/[^"']+)["'][^>]*>(.*?)</a>`)
	reTitleHeading = regexp.MustCompile(`(?is)<h[23][^>]*class=["'][^"']*entry-title[^"']*["'][^>]*>\s*<a[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>\s*</h[23]>`)
	reAudio        = regexp.MustCompile(`(?i)\b(Hindi|Dual Audio|Multi Audio|English|Tamil|Telugu|Kannada|Malayalam|Bengali|Bhojpuri|Punjabi)\b`)
	reSizes        = regexp.MustCompile(`(?i)\b(\d+(?:\.\d+)?\s*(?:MB|GB))\b`)
	reStoryline    = regexp.MustCompile(`(?is)<h3[^>]*>Storyline:?</h3>\s*<p>(.*?)</p>`)

	// Abhilinks & HubCloud third-party provider regexes
	reAbhiQualitySection = regexp.MustCompile(`(?is)<h[345][^>]*>(.*?)</h[345]>\s*<div[^>]*class=["']downloads-btns-div["'][^>]*>(.*?)</div>`)
	reAbhiBtnLink        = regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
	reHubCloudGenerator  = regexp.MustCompile(`(?is)<a\s+[^>]*href=["'](https?://[^"']+/hubcloud\.php[^"']+)["'][^>]*>`)
	reHubCloudGenScript  = regexp.MustCompile(`(?i)https?://[^\s"']+/hubcloud\.php[^\s"']+`)
	reHubCloudDirectBtn  = regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
)

// ── STRUCTS & SCHEMAS ─────────────────────────────────────────────────────

type WPPostEmbed struct {
	ID    int `json:"id"`
	Title struct {
		Rendered string `json:"rendered"`
	} `json:"title"`
	Link    string `json:"link"`
	Content struct {
		Rendered string `json:"rendered"`
	} `json:"content"`
	Excerpt struct {
		Rendered string `json:"rendered"`
	} `json:"excerpt"`
	Date string `json:"date"`
	Meta struct {
		FifuImageURL string `json:"fifu_image_url"`
	} `json:"meta"`
	Embedded struct {
		FeaturedMedia []struct {
			SourceURL string `json:"source_url"`
		} `json:"wp:featuredmedia"`
		Term [][]struct {
			Name     string `json:"name"`
			Taxonomy string `json:"taxonomy"`
		} `json:"wp:term"`
	} `json:"_embedded"`
}

type WPTermItem struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
	Slug string `json:"slug"`
}

type DirectCDNLink struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

type ProviderLink struct {
	Provider     string          `json:"provider"`
	URL          string          `json:"url"`
	DirectGenURL string          `json:"direct_gen_url,omitempty"`
	DirectLinks  []DirectCDNLink `json:"direct_links,omitempty"`
}

type QualityGroup struct {
	Quality   string         `json:"quality"`
	Providers []ProviderLink `json:"providers"`
}

type SearchResponse struct {
	Query        string         `json:"query"`
	BaseURL      string         `json:"base_url"`
	TotalResults int            `json:"total_results"`
	FetchedAt    string         `json:"fetched_at"`
	Results      []SearchResult `json:"results"`
}

type DownloadHub struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

type SearchResult struct {
	ID             int            `json:"id"`
	Title          string         `json:"title"`
	URL            string         `json:"url"`
	PosterURL      *string        `json:"poster_url,omitempty"`
	QualityBadge   *string        `json:"quality_badge,omitempty"`
	ReleaseYear    *string        `json:"release_year,omitempty"`
	AudioLanguages []string       `json:"audio_languages,omitempty"`
	FileSizes      []string       `json:"file_sizes,omitempty"`
	Categories     []string       `json:"categories,omitempty"`
	Synopsis       string         `json:"synopsis,omitempty"`
	DownloadHubs   []DownloadHub  `json:"download_hubs,omitempty"`
	AbhilinksURLs  []string       `json:"abhilinks_urls,omitempty"`
	QualityGroups  []QualityGroup `json:"quality_groups,omitempty"`
	RelevanceScore int            `json:"relevance_score"`
	Source         string         `json:"source"`
}

// ── HTTP CLIENT & HELPER FUNCTIONS ────────────────────────────────────────

func fetchWithRetry(ctx context.Context, client *http.Client, req *http.Request) (*http.Response, error) {
	var resp *http.Response
	var err error

	for attempt := 0; attempt <= MaxRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt*300) * time.Millisecond)
		}
		resp, err = client.Do(req)
		if err == nil && resp.StatusCode == http.StatusOK {
			return resp, nil
		}
		if resp != nil {
			resp.Body.Close()
		}
	}
	return nil, fmt.Errorf("HTTP request to %s failed after %d retries: %v", req.URL.String(), MaxRetries, err)
}

func cleanText(raw string) string {
	s := html.UnescapeString(raw)
	s = reHTMLTag.ReplaceAllString(s, "")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\t", " ")
	for strings.Contains(s, "  ") {
		s = strings.ReplaceAll(s, "  ", " ")
	}
	return strings.TrimSpace(s)
}

func parseMetadataFromTitle(title string) (*string, *string, []string, []string) {
	var quality *string
	var year *string

	badgeMatches := reBadge.FindAllString(title, -1)
	badgeMap := make(map[string]bool)
	var badges []string
	for _, b := range badgeMatches {
		upper := strings.ToUpper(b)
		if !badgeMap[upper] {
			badgeMap[upper] = true
			badges = append(badges, upper)
		}
	}
	if len(badges) > 0 {
		qStr := strings.Join(badges, ", ")
		quality = &qStr
	}

	if yearMatch := reYear.FindStringSubmatch(title); len(yearMatch) > 1 {
		y := yearMatch[1]
		year = &y
	}

	audioMatches := reAudio.FindAllString(title, -1)
	audioMap := make(map[string]bool)
	var audioList []string
	for _, a := range audioMatches {
		norm := strings.Title(strings.ToLower(a))
		if !audioMap[norm] {
			audioMap[norm] = true
			audioList = append(audioList, norm)
		}
	}

	sizeMatches := reSizes.FindAllString(title, -1)
	var sizes []string
	sizeMap := make(map[string]bool)
	for _, sz := range sizeMatches {
		upper := strings.ToUpper(sz)
		if !sizeMap[upper] {
			sizeMap[upper] = true
			sizes = append(sizes, upper)
		}
	}

	return quality, year, audioList, sizes
}

func calculateRelevance(query, title string) int {
	qLower := strings.ToLower(query)
	tLower := strings.ToLower(title)

	stopWords := map[string]bool{"the": true, "of": true, "in": true, "a": true, "an": true, "and": true, "or": true, "to": true, "for": true}

	score := 0
	if strings.Contains(tLower, qLower) {
		score += 50
	}

	qWords := strings.Fields(qLower)
	meaningfulWords := 0
	matchedWords := 0

	for _, w := range qWords {
		if stopWords[w] {
			continue
		}
		meaningfulWords++
		matched := false
		if len(w) > 2 && strings.Contains(tLower, w) {
			score += 20
			matched = true
		} else if len(w) > 3 && strings.HasSuffix(w, "s") {
			stem := w[:len(w)-1]
			if strings.Contains(tLower, stem) {
				score += 18
				matched = true
			}
		}
		if matched {
			matchedWords++
		}
	}

	if meaningfulWords > 0 && matchedWords == 0 {
		return 0
	}

	if strings.HasPrefix(tLower, qLower) {
		score += 30
	}
	return score
}

func sanitizeQuery(query string) string {
	q := reBadge.ReplaceAllString(query, "")
	q = reYear.ReplaceAllString(q, "")
	q = reAudio.ReplaceAllString(q, "")

	words := strings.Fields(q)
	for i, w := range words {
		if len(w) > 4 && strings.HasSuffix(strings.ToLower(w), "s") {
			words[i] = w[:len(w)-1]
		}
	}
	return strings.TrimSpace(strings.Join(words, " "))
}

// ── THIRD-PARTY DOMAIN RESOLVERS (ABHILINKS & HUBCLOUD) ────────────────────

func parseAbhilinksDirectProviders(ctx context.Context, client *http.Client, abhiURL string) ([]QualityGroup, []DownloadHub) {
	req, err := http.NewRequestWithContext(ctx, "GET", abhiURL, nil)
	if err != nil {
		return nil, nil
	}
	req.Header.Set("User-Agent", DefaultUserAgent)

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return nil, nil
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil
	}

	htmlContent := string(body)

	audioTag := ""
	reTitleTag := regexp.MustCompile(`(?is)<title>(.*?)</title>`)
	if tm := reTitleTag.FindStringSubmatch(htmlContent); len(tm) > 1 {
		pageTitleTag := cleanText(tm[1])
		reBrackets := regexp.MustCompile(`\[(.*?)\]`)
		bMatches := reBrackets.FindAllStringSubmatch(pageTitleTag, -1)
		for _, bm := range bMatches {
			if len(bm) > 1 {
				bContent := bm[1]
				bLower := strings.ToLower(bContent)
				if strings.Contains(bLower, "kannada") || strings.Contains(bLower, "telugu") || strings.Contains(bLower, "hindi") || strings.Contains(bLower, "tamil") || strings.Contains(bLower, "multi") {
					audioTag = fmt.Sprintf("[%s]", bContent)
					break
				}
			}
		}
	}

	sections := reAbhiQualitySection.FindAllStringSubmatch(htmlContent, -1)

	var qualityGroups []QualityGroup
	var hubs []DownloadHub
	hubMap := make(map[string]bool)

	for _, sec := range sections {
		if len(sec) < 3 {
			continue
		}
		qualTitle := cleanText(sec[1])
		if strings.Contains(strings.ToLower(qualTitle), "episodes:") || strings.Contains(strings.ToLower(qualTitle), "episode") {
			reEpNum := regexp.MustCompile(`(?i)Episodes?:\s*(\d+)`)
			if m := reEpNum.FindStringSubmatch(qualTitle); len(m) > 1 {
				qualTitle = fmt.Sprintf("Episode %s [Single Link]", m[1])
			}
		}
		if audioTag != "" && !strings.Contains(qualTitle, audioTag) {
			qualTitle = fmt.Sprintf("%s %s", qualTitle, audioTag)
		}
		btnsHTML := sec[2]

		btnMatches := reAbhiBtnLink.FindAllStringSubmatch(btnsHTML, -1)
		var providers []ProviderLink

		for _, bm := range btnMatches {
			if len(bm) < 3 {
				continue
			}
			pURL := bm[1]
			pName := cleanText(bm[2])
			if pName == "" {
				pName = "Download Server"
			}

			pLink := ProviderLink{
				Provider: pName,
				URL:      pURL,
			}

			if strings.Contains(strings.ToLower(pName), "hubcloud") || strings.Contains(pURL, "hubcloud") {
				genURL := resolveHubCloudGenURL(ctx, client, pURL)
				if genURL != "" {
					pLink.DirectGenURL = genURL
					pLink.DirectLinks = resolveHubCloudDirectLinks(ctx, client, genURL, pURL)
				}
			} else if strings.Contains(strings.ToLower(pName), "gdflix") || strings.Contains(pURL, "gdflix") {
				pLink.DirectLinks = resolveGDFlixDirectLinks(ctx, client, pURL)
			} else if strings.Contains(strings.ToLower(pName), "filepress") || strings.Contains(pURL, "filepress") || strings.Contains(pURL, "filebee") {
				pLink.DirectLinks = resolveFilePressDirectLinks(ctx, client, pURL)
			}

			providers = append(providers, pLink)

			hKey := fmt.Sprintf("%s (%s)|%s", pName, qualTitle, pURL)
			if !hubMap[hKey] {
				hubMap[hKey] = true
				hubs = append(hubs, DownloadHub{
					Label: fmt.Sprintf("%s [%s]", pName, qualTitle),
					URL:   pURL,
				})
			}
		}

		if len(providers) > 0 {
			qualityGroups = append(qualityGroups, QualityGroup{
				Quality:   qualTitle,
				Providers: providers,
			})
		}
	}

	return qualityGroups, hubs
}

func resolveHubCloudGenURL(ctx context.Context, client *http.Client, hubURL string) string {
	req, err := http.NewRequestWithContext(ctx, "GET", hubURL, nil)
	if err != nil {
		return ""
	}
	req.Header.Set("User-Agent", DefaultUserAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return ""
	}

	bodyStr := string(body)
	if match := reHubCloudGenerator.FindStringSubmatch(bodyStr); len(match) > 1 {
		return html.UnescapeString(match[1])
	}
	if match := reHubCloudGenScript.FindString(bodyStr); match != "" {
		return html.UnescapeString(match)
	}
	return ""
}

func resolveHubCloudDirectLinks(ctx context.Context, client *http.Client, genURL, hubURL string) []DirectCDNLink {
	req, err := http.NewRequestWithContext(ctx, "GET", genURL, nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", DefaultUserAgent)
	req.Header.Set("Referer", hubURL)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil
	}

	bodyStr := string(body)
	matches := reHubCloudDirectBtn.FindAllStringSubmatch(bodyStr, -1)

	var directLinks []DirectCDNLink
	seen := make(map[string]bool)

	for _, m := range matches {
		if len(m) < 3 {
			continue
		}
		href := html.UnescapeString(m[1])
		label := cleanText(m[2])

		if label == "" {
			continue
		}

		lowerHref := strings.ToLower(href)
		lowerLabel := strings.ToLower(label)

		isDownloadBtn := strings.Contains(lowerLabel, "download") ||
			strings.Contains(lowerLabel, "server") ||
			strings.Contains(lowerLabel, "pixel") ||
			strings.Contains(lowerHref, "r2.cloudflarestorage.com") ||
			strings.Contains(lowerHref, "gpdl.hubcloud") ||
			strings.Contains(lowerHref, "pixeldrain") ||
			strings.Contains(lowerHref, "storage.googleapis.com")

		isIgnored := strings.Contains(lowerHref, "tinyurl") ||
			strings.Contains(lowerHref, "t.me") ||
			strings.Contains(lowerHref, "google.com/search") ||
			strings.Contains(lowerHref, "hubcloud.cx/drive/admin")

		if isDownloadBtn && !isIgnored && !seen[href] {
			seen[href] = true
			directLinks = append(directLinks, DirectCDNLink{
				Label: label,
				URL:   href,
			})
		}
	}

	return directLinks
}

func resolveGDFlixDirectLinks(ctx context.Context, client *http.Client, gdflixURL string) []DirectCDNLink {
	req, err := http.NewRequestWithContext(ctx, "GET", gdflixURL, nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", DefaultUserAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil
	}

	bodyStr := string(body)
	matches := reAbhiBtnLink.FindAllStringSubmatch(bodyStr, -1)

	var directLinks []DirectCDNLink
	seen := make(map[string]bool)

	for _, m := range matches {
		if len(m) < 3 {
			continue
		}
		href := html.UnescapeString(m[1])
		label := cleanText(m[2])

		if label == "" {
			continue
		}

		lowerHref := strings.ToLower(href)
		lowerLabel := strings.ToLower(label)

		isDownloadBtn := strings.Contains(lowerLabel, "instant") ||
			strings.Contains(lowerLabel, "cloud download") ||
			strings.Contains(lowerLabel, "pixeldrain") ||
			strings.Contains(lowerLabel, "gofile") ||
			strings.Contains(lowerHref, "instant.busycdn.xyz") ||
			strings.Contains(lowerHref, "r2.dev") ||
			strings.Contains(lowerHref, "pixeldrain.dev") ||
			strings.Contains(lowerHref, "goflix.sbs")

		isIgnored := strings.Contains(lowerHref, "gdflix.io") ||
			strings.Contains(lowerHref, "/login") ||
			strings.Contains(lowerHref, "t.me")

		if isDownloadBtn && !isIgnored && !seen[href] {
			seen[href] = true
			if strings.HasPrefix(href, "/") {
				href = "https://gdflix.dev" + href
			}
			directLinks = append(directLinks, DirectCDNLink{
				Label: label,
				URL:   href,
			})
		}
	}

	return directLinks
}

func resolveFilePressDirectLinks(ctx context.Context, client *http.Client, filepressURL string) []DirectCDNLink {
	parts := strings.Split(filepressURL, "/file/")
	if len(parts) < 2 {
		return nil
	}
	fileID := strings.Trim(parts[1], "/")
	if len(fileID) > 24 {
		fileID = fileID[:24]
	}

	u, err := url.Parse(filepressURL)
	if err != nil {
		return nil
	}
	domain := fmt.Sprintf("%s://%s", u.Scheme, u.Host)

	apiURL := fmt.Sprintf("%s/api/file/get/%s", domain, fileID)
	req, err := http.NewRequestWithContext(ctx, "GET", apiURL, nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", DefaultUserAgent)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Referer", filepressURL)

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil
	}

	type FPResponse struct {
		Status bool `json:"status"`
		Data   struct {
			ID                string `json:"_id"`
			Name              string `json:"name"`
			Size              string `json:"size"`
			TelegramLink      string `json:"TelegramLink"`
			AlternativeSource []struct {
				Name string `json:"name"`
				URL  string `json:"url"`
			} `json:"alternativeSource"`
		} `json:"data"`
	}

	var fp FPResponse
	if err := json.Unmarshal(body, &fp); err != nil {
		return nil
	}

	var directLinks []DirectCDNLink

	if fp.Data.Name != "" {
		szMB := ""
		if bytes, err := strconv.ParseInt(fp.Data.Size, 10, 64); err == nil && bytes > 0 {
			szMB = fmt.Sprintf(" (%.2f MB)", float64(bytes)/(1024*1024))
		}
		directLinks = append(directLinks, DirectCDNLink{
			Label: fmt.Sprintf("FilePress API Target: %s%s", fp.Data.Name, szMB),
			URL:   filepressURL,
		})
	}

	for _, alt := range fp.Data.AlternativeSource {
		if alt.URL != "" {
			directLinks = append(directLinks, DirectCDNLink{
				Label: fmt.Sprintf("Watch Online Stream [%s]", alt.Name),
				URL:   alt.URL,
			})
		}
	}

	if fp.Data.TelegramLink != "" {
		directLinks = append(directLinks, DirectCDNLink{
			Label: "Telegram Direct Channel",
			URL:   fp.Data.TelegramLink,
		})
	}

	return directLinks
}

func resolveDeepDetails(ctx context.Context, client *http.Client, targetURL, baseURL string, item *SearchResult) {
	req, err := http.NewRequestWithContext(ctx, "GET", targetURL, nil)
	if err == nil {
		req.Header.Set("User-Agent", DefaultUserAgent)
		resp, err := fetchWithRetry(ctx, client, req)
		if err == nil {
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err == nil {
				htmlContent := string(body)

				if item.Title == "Resolved Page" || item.Title == "" {
					reH1 := regexp.MustCompile(`(?is)<h1[^>]*class=["'][^"']*entry-title[^"']*["'][^>]*>(.*?)</h1>`)
					if h1Match := reH1.FindStringSubmatch(htmlContent); len(h1Match) > 1 {
						cleanT := cleanText(h1Match[1])
						if cleanT != "" {
							item.Title = cleanT
							q, y, audioList, sizes := parseMetadataFromTitle(cleanT)
							item.QualityBadge = q
							item.ReleaseYear = y
							item.AudioLanguages = audioList
							item.FileSizes = sizes
						}
					}
				}

				if storyMatch := reStoryline.FindStringSubmatch(htmlContent); len(storyMatch) > 1 {
					cleanedStory := cleanText(storyMatch[1])
					if len(cleanedStory) > 10 {
						item.Synopsis = cleanedStory
					}
				}

				abhiMatches := reAbhiAnchor.FindAllStringSubmatch(htmlContent, -1)
				urlMap := make(map[string]bool)

				for _, m := range abhiMatches {
					if len(m) >= 2 {
						fullURL := m[1]
						if !urlMap[fullURL] {
							urlMap[fullURL] = true
							item.AbhilinksURLs = append(item.AbhilinksURLs, fullURL)
						}
					}
				}

				if len(item.AbhilinksURLs) == 0 {
					rawURLs := reAbhiURLOnly.FindAllString(htmlContent, -1)
					for _, u := range rawURLs {
						if !urlMap[u] {
							urlMap[u] = true
							item.AbhilinksURLs = append(item.AbhilinksURLs, u)
						}
					}
				}
			}
		}
	}

	var allGroups []QualityGroup
	var allHubs []DownloadHub
	groupSeen := make(map[string]bool)

	for _, abhiURL := range item.AbhilinksURLs {
		groups, hubs := parseAbhilinksDirectProviders(ctx, client, abhiURL)
		for _, g := range groups {
			if !groupSeen[g.Quality] {
				groupSeen[g.Quality] = true
				allGroups = append(allGroups, g)
			}
		}
		allHubs = append(allHubs, hubs...)
	}

	item.QualityGroups = allGroups
	if len(allHubs) > 0 {
		item.DownloadHubs = allHubs
	}
}

// ── MOVIESHUNT.WORK LIVE SEARCH ENGINES ───────────────────────────────────

func fetchPostsByTagOrCategory(ctx context.Context, client *http.Client, baseURL, taxonomy, query string, limit int) ([]SearchResult, error) {
	apiURL := fmt.Sprintf("%s/wp-json/wp/v2/%s?search=%s&per_page=5", baseURL, taxonomy, url.QueryEscape(query))
	req, err := http.NewRequestWithContext(ctx, "GET", apiURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", DefaultUserAgent)

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var terms []WPTermItem
	if err := json.Unmarshal(body, &terms); err != nil || len(terms) == 0 {
		return nil, err
	}

	var idStrs []string
	for _, t := range terms {
		idStrs = append(idStrs, strconv.Itoa(t.ID))
	}

	postsURL := fmt.Sprintf("%s/wp-json/wp/v2/posts?%s=%s&per_page=%d&_embed=1", baseURL, taxonomy, strings.Join(idStrs, ","), limit)
	req2, err := http.NewRequestWithContext(ctx, "GET", postsURL, nil)
	if err != nil {
		return nil, err
	}
	req2.Header.Set("User-Agent", DefaultUserAgent)

	resp2, err := fetchWithRetry(ctx, client, req2)
	if err != nil {
		return nil, err
	}
	defer resp2.Body.Close()

	body2, err := io.ReadAll(resp2.Body)
	if err != nil {
		return nil, err
	}

	var posts []WPPostEmbed
	if err := json.Unmarshal(body2, &posts); err != nil {
		return nil, err
	}

	results := make([]SearchResult, 0, len(posts))
	for _, p := range posts {
		cleanTitle := cleanText(p.Title.Rendered)
		q, y, audioList, sizes := parseMetadataFromTitle(cleanTitle)

		res := SearchResult{
			ID:             p.ID,
			Title:          cleanTitle,
			URL:            p.Link,
			Synopsis:       cleanText(p.Excerpt.Rendered),
			QualityBadge:   q,
			ReleaseYear:    y,
			AudioLanguages: audioList,
			FileSizes:      sizes,
			RelevanceScore: calculateRelevance(query, cleanTitle),
			Source:         fmt.Sprintf("WP %s Search Loophole", strings.Title(taxonomy)),
		}

		if len(p.Embedded.FeaturedMedia) > 0 && p.Embedded.FeaturedMedia[0].SourceURL != "" {
			poster := p.Embedded.FeaturedMedia[0].SourceURL
			res.PosterURL = &poster
		}
		results = append(results, res)
	}

	return results, nil
}

func fetchWPRESTSearch(ctx context.Context, client *http.Client, baseURL, query string, limit int) ([]SearchResult, error) {
	apiURL := fmt.Sprintf("%s/wp-json/wp/v2/posts?search=%s&per_page=%d&_embed=1", baseURL, url.QueryEscape(query), limit)

	req, err := http.NewRequestWithContext(ctx, "GET", apiURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", DefaultUserAgent)
	req.Header.Set("Accept", "application/json")

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var posts []WPPostEmbed
	if err := json.Unmarshal(body, &posts); err != nil {
		return nil, err
	}

	results := make([]SearchResult, 0, len(posts))
	for _, p := range posts {
		titleClean := cleanText(p.Title.Rendered)
		q, y, audioList, sizes := parseMetadataFromTitle(titleClean)

		res := SearchResult{
			ID:             p.ID,
			Title:          titleClean,
			URL:            p.Link,
			Synopsis:       cleanText(p.Excerpt.Rendered),
			QualityBadge:   q,
			ReleaseYear:    y,
			AudioLanguages: audioList,
			FileSizes:      sizes,
			RelevanceScore: calculateRelevance(query, titleClean),
			Source:         "WP REST API",
		}

		if len(p.Embedded.FeaturedMedia) > 0 && p.Embedded.FeaturedMedia[0].SourceURL != "" {
			poster := p.Embedded.FeaturedMedia[0].SourceURL
			res.PosterURL = &poster
		} else if p.Meta.FifuImageURL != "" {
			poster := p.Meta.FifuImageURL
			res.PosterURL = &poster
		}

		for _, terms := range p.Embedded.Term {
			for _, term := range terms {
				if term.Taxonomy == "category" && term.Name != "Movies" && term.Name != "Download Movies" {
					res.Categories = append(res.Categories, term.Name)
				}
			}
		}

		results = append(results, res)
	}

	return results, nil
}

func fetchHTMLSearch(ctx context.Context, client *http.Client, baseURL, query string, limit int) ([]SearchResult, error) {
	searchURL := fmt.Sprintf("%s/?s=%s", baseURL, url.QueryEscape(query))

	req, err := http.NewRequestWithContext(ctx, "GET", searchURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", DefaultUserAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	htmlContent := string(body)
	blocks := strings.Split(htmlContent, "<article")

	var results []SearchResult
	seen := make(map[string]bool)

	for _, rawBlock := range blocks[1:] {
		if len(results) >= limit {
			break
		}

		block := rawBlock
		if endIdx := strings.Index(block, "</article>"); endIdx != -1 {
			block = block[:endIdx]
		}

		postID := 0
		if idMatch := rePostID.FindStringSubmatch(block); len(idMatch) > 1 {
			postID, _ = strconv.Atoi(idMatch[1])
		}

		postURL := ""
		postTitle := ""

		if hMatch := reTitleHeading.FindStringSubmatch(block); len(hMatch) > 2 {
			postURL = html.UnescapeString(hMatch[1])
			postTitle = cleanText(hMatch[2])
		} else if hrefMatch := reHrefTitle.FindStringSubmatch(block); len(hrefMatch) > 2 {
			postURL = html.UnescapeString(hrefMatch[1])
			postTitle = cleanText(hrefMatch[2])
		}

		if postURL == "" || postTitle == "" || seen[postURL] {
			continue
		}
		seen[postURL] = true

		q, y, audioList, sizes := parseMetadataFromTitle(postTitle)

		res := SearchResult{
			ID:             postID,
			Title:          postTitle,
			URL:            postURL,
			QualityBadge:   q,
			ReleaseYear:    y,
			AudioLanguages: audioList,
			FileSizes:      sizes,
			RelevanceScore: calculateRelevance(query, postTitle),
			Source:         "HTML Scraper",
		}

		results = append(results, res)
	}

	return results, nil
}

// Pure Live Multi-Source Search Coordinator
func searchMovieshuntParallel(ctx context.Context, client *http.Client, baseURL, query string, limit int, deep bool) ([]SearchResult, error) {
	type searchRes struct {
		results []SearchResult
		err     error
	}

	ch := make(chan searchRes, 3)
	var wg sync.WaitGroup

	// Engine 1: WP REST API
	wg.Add(1)
	go func() {
		defer wg.Done()
		r, err := fetchWPRESTSearch(ctx, client, baseURL, query, limit)
		ch <- searchRes{results: r, err: err}
	}()

	// Engine 2: HTML Search
	wg.Add(1)
	go func() {
		defer wg.Done()
		r, err := fetchHTMLSearch(ctx, client, baseURL, query, limit)
		ch <- searchRes{results: r, err: err}
	}()

	// Engine 3: Tag Search Expansion
	wg.Add(1)
	go func() {
		defer wg.Done()
		r, err := fetchPostsByTagOrCategory(ctx, client, baseURL, "tags", query, limit)
		ch <- searchRes{results: r, err: err}
	}()

	wg.Wait()
	close(ch)

	mergedMap := make(map[string]*SearchResult)

	for sr := range ch {
		if sr.err != nil {
			continue
		}
		for i := range sr.results {
			item := sr.results[i]
			key := item.URL
			if key == "" && item.ID > 0 {
				key = fmt.Sprintf("id-%d", item.ID)
			}
			if key == "" {
				key = item.Title
			}

			if existing, found := mergedMap[key]; found {
				if existing.PosterURL == nil && item.PosterURL != nil {
					existing.PosterURL = item.PosterURL
				}
				if len(existing.Categories) == 0 && len(item.Categories) > 0 {
					existing.Categories = item.Categories
				}
				if existing.Synopsis == "" && item.Synopsis != "" {
					existing.Synopsis = item.Synopsis
				}
			} else {
				itemCopy := item
				mergedMap[key] = &itemCopy
			}
		}
	}

	var resultList []SearchResult
	for _, item := range mergedMap {
		if item.RelevanceScore > 0 {
			resultList = append(resultList, *item)
		}
	}

	// Soft Fallback Search with sanitized & stemmed query if no relevant results found
	if len(resultList) == 0 {
		cleanQ := sanitizeQuery(query)
		if cleanQ != "" && cleanQ != query {
			rFallback, err := fetchWPRESTSearch(ctx, client, baseURL, cleanQ, limit)
			if err == nil && len(rFallback) > 0 {
				for _, fbItem := range rFallback {
					if fbItem.RelevanceScore > 0 {
						resultList = append(resultList, fbItem)
					}
				}
			}
			if len(resultList) == 0 {
				rHTMLFallback, err := fetchHTMLSearch(ctx, client, baseURL, cleanQ, limit)
				if err == nil && len(rHTMLFallback) > 0 {
					for _, fbItem := range rHTMLFallback {
						if fbItem.RelevanceScore > 0 {
							resultList = append(resultList, fbItem)
						}
					}
				}
			}
		}
	}

	// Sort by relevance score
	sort.Slice(resultList, func(i, j int) bool {
		return resultList[i].RelevanceScore > resultList[j].RelevanceScore
	})

	if len(resultList) > limit {
		resultList = resultList[:limit]
	}

	// Deep resolution (resolves Abhilinks & HubCloud for direct CDN download links)
	if deep && len(resultList) > 0 {
		var deepWg sync.WaitGroup
		for i := range resultList {
			deepWg.Add(1)
			go func(idx int) {
				defer deepWg.Done()
				resolveDeepDetails(ctx, client, resultList[idx].URL, baseURL, &resultList[idx])
			}(i)
		}
		deepWg.Wait()
	}

	return resultList, nil
}

// DIRECT LOOKUP BY POST ID OR URL
func fetchSinglePostByIDOrURL(ctx context.Context, client *http.Client, baseURL, input string, deep bool) (*SearchResult, error) {
	postID := 0
	targetURL := ""

	if id, err := strconv.Atoi(input); err == nil {
		postID = id
	} else if strings.HasPrefix(input, "http") {
		targetURL = input
		if idMatch := rePostID.FindStringSubmatch(input); len(idMatch) > 1 {
			postID, _ = strconv.Atoi(idMatch[1])
		}
	}

	var item SearchResult

	if postID > 0 {
		apiURL := fmt.Sprintf("%s/wp-json/wp/v2/posts/%d?_embed=1", baseURL, postID)
		req, err := http.NewRequestWithContext(ctx, "GET", apiURL, nil)
		if err == nil {
			req.Header.Set("User-Agent", DefaultUserAgent)
			resp, err := fetchWithRetry(ctx, client, req)
			if err == nil {
				defer resp.Body.Close()
				body, _ := io.ReadAll(resp.Body)
				var p WPPostEmbed
				if err := json.Unmarshal(body, &p); err == nil {
					cleanTitle := cleanText(p.Title.Rendered)
					q, y, audioList, sizes := parseMetadataFromTitle(cleanTitle)

					item = SearchResult{
						ID:             p.ID,
						Title:          cleanTitle,
						URL:            p.Link,
						Synopsis:       cleanText(p.Excerpt.Rendered),
						QualityBadge:   q,
						ReleaseYear:    y,
						AudioLanguages: audioList,
						FileSizes:      sizes,
						Source:         "Direct Post ID Resolver",
					}
					if len(p.Embedded.FeaturedMedia) > 0 {
						poster := p.Embedded.FeaturedMedia[0].SourceURL
						item.PosterURL = &poster
					}
					targetURL = p.Link
				}
			}
		}
	}

	if item.URL == "" && targetURL != "" {
		item.URL = targetURL
		item.Title = "Resolved Page"
		item.Source = "Direct URL Resolver"
	}

	if item.URL != "" && deep {
		resolveDeepDetails(ctx, client, item.URL, baseURL, &item)
	}

	return &item, nil
}

// ── FILTERING ─────────────────────────────────────────────────────────────

func filterResults(results []SearchResult, targetYear, targetQuality, targetAudio string) []SearchResult {
	if targetYear == "" && targetQuality == "" && targetAudio == "" {
		return results
	}

	var filtered []SearchResult
	for _, item := range results {
		if targetYear != "" {
			if item.ReleaseYear == nil || *item.ReleaseYear != targetYear {
				continue
			}
		}

		if targetQuality != "" {
			if item.QualityBadge == nil || !strings.Contains(strings.ToLower(*item.QualityBadge), strings.ToLower(targetQuality)) {
				continue
			}
		}

		if targetAudio != "" {
			foundAudio := false
			for _, a := range item.AudioLanguages {
				if strings.Contains(strings.ToLower(a), strings.ToLower(targetAudio)) {
					foundAudio = true
					break
				}
			}
			if !foundAudio && !strings.Contains(strings.ToLower(item.Title), strings.ToLower(targetAudio)) {
				continue
			}
		}

		filtered = append(filtered, item)
	}
	return filtered
}

// ── RENDER & FORMATTERS (CLI MODE) ────────────────────────────────────────

func renderCards(response SearchResponse) {
	fmt.Println("=========================================================================")
	fmt.Printf("%s🔍 MoviesHunt Search Results for: '%s' (%d found)%s\n", ColorBold+ColorCyan, response.Query, response.TotalResults, ColorReset)
	fmt.Printf("%s🌐 Base URL: %s | Timestamp: %s%s\n", ColorGray, response.BaseURL, response.FetchedAt, ColorReset)
	fmt.Println("=========================================================================")

	if response.TotalResults == 0 {
		fmt.Printf("%sNo matching movies or series found on MoviesHunt.%s\n", ColorYellow, ColorReset)
		return
	}

	for i, item := range response.Results {
		fmt.Printf("\n%s[%d] %s%s\n", ColorBold+ColorGreen, i+1, item.Title, ColorReset)
		fmt.Printf("    🔗 %sLink:%s %s\n", ColorBold, ColorReset, item.URL)

		if item.ReleaseYear != nil {
			fmt.Printf("    📅 %sYear:%s %s\n", ColorBold, ColorReset, *item.ReleaseYear)
		}
		if item.QualityBadge != nil {
			fmt.Printf("    🏷️  %sQuality:%s %s%s%s\n", ColorBold, ColorReset, ColorYellow, *item.QualityBadge, ColorReset)
		}
		if len(item.AudioLanguages) > 0 {
			fmt.Printf("    🔊 %sAudio:%s %s\n", ColorBold, ColorReset, strings.Join(item.AudioLanguages, ", "))
		}
		if len(item.FileSizes) > 0 {
			fmt.Printf("    📦 %sAvailable Sizes:%s %s\n", ColorBold, ColorReset, strings.Join(item.FileSizes, ", "))
		}
		if item.PosterURL != nil {
			fmt.Printf("    🖼️  %sPoster:%s %s\n", ColorBold, ColorReset, *item.PosterURL)
		}

		if len(item.QualityGroups) > 0 {
			fmt.Printf("    ⚡ %sDirect CDN Download Servers (By Resolution):%s\n", ColorBold+ColorMagenta, ColorReset)
			for _, qg := range item.QualityGroups {
				fmt.Printf("       • %s%s%s:\n", ColorBold+ColorYellow, qg.Quality, ColorReset)
				for _, p := range qg.Providers {
					genInfo := ""
					if p.DirectGenURL != "" {
						genInfo = fmt.Sprintf(" %s(Generator: %s)%s", ColorGreen, p.DirectGenURL, ColorReset)
					}
					fmt.Printf("         - %s %s->%s %s%s\n", p.Provider, ColorGray, ColorReset, p.URL, genInfo)
					for _, dLink := range p.DirectLinks {
						fmt.Printf("           🎯 %s[%s]%s %s->%s %s\n", ColorBold+ColorCyan, dLink.Label, ColorReset, ColorGray, ColorReset, dLink.URL)
					}
				}
			}
		} else if len(item.DownloadHubs) > 0 {
			fmt.Printf("    📥 %sDownload Hubs (%d):%s\n", ColorBold+ColorMagenta, len(item.DownloadHubs), ColorReset)
			for _, hub := range item.DownloadHubs {
				fmt.Printf("       • %s %s->%s %s\n", hub.Label, ColorGray, ColorReset, hub.URL)
			}
		} else if len(item.AbhilinksURLs) > 0 {
			fmt.Printf("    📥 %sAbhilinks Archives:%s %s\n", ColorBold+ColorMagenta, ColorReset, strings.Join(item.AbhilinksURLs, ", "))
		}

		if item.Synopsis != "" {
			snip := item.Synopsis
			if len(snip) > 130 {
				snip = snip[:127] + "..."
			}
			fmt.Printf("    📝 %sSynopsis:%s %s%s%s\n", ColorBold, ColorReset, ColorGray, snip, ColorReset)
		}
	}
	fmt.Println("\n=========================================================================")
}

func renderTable(response SearchResponse) {
	fmt.Printf("\n%-4s | %-55s | %-6s | %-10s | %-25s\n", "#", "Title", "Year", "Quality", "Source")
	fmt.Println(strings.Repeat("-", 110))
	for i, item := range response.Results {
		year := "N/A"
		if item.ReleaseYear != nil {
			year = *item.ReleaseYear
		}
		qual := "N/A"
		if item.QualityBadge != nil {
			qual = *item.QualityBadge
		}
		t := item.Title
		if len(t) > 55 {
			t = t[:52] + "..."
		}
		fmt.Printf("%-4d | %-55s | %-6s | %-10s | %-25s\n", i+1, t, year, qual, item.Source)
	}
	fmt.Println(strings.Repeat("-", 110))
}

func renderCompact(response SearchResponse) {
	for i, item := range response.Results {
		year := "N/A"
		if item.ReleaseYear != nil {
			year = *item.ReleaseYear
		}
		qual := "N/A"
		if item.QualityBadge != nil {
			qual = *item.QualityBadge
		}
		fmt.Printf("[%d] %s | %s | %s | %s\n", i+1, item.Title, year, qual, item.URL)
	}
}

func renderMarkdown(response SearchResponse) {
	fmt.Printf("# MoviesHunt Search Results for `%s`\n\n", response.Query)
	fmt.Printf("- **Base URL**: %s\n", response.BaseURL)
	fmt.Printf("- **Total Results**: %d\n", response.TotalResults)
	fmt.Printf("- **Fetched At**: %s\n\n", response.FetchedAt)

	fmt.Println("| # | Title | Year | Quality | URL | CDN Download Servers |")
	fmt.Println("|---|---|---|---|---|---|")

	for i, item := range response.Results {
		year := "N/A"
		if item.ReleaseYear != nil {
			year = *item.ReleaseYear
		}
		qual := "N/A"
		if item.QualityBadge != nil {
			qual = *item.QualityBadge
		}
		links := "None"
		if len(item.QualityGroups) > 0 {
			links = fmt.Sprintf("%d Resolutions / %d Servers", len(item.QualityGroups), len(item.DownloadHubs))
		} else if len(item.AbhilinksURLs) > 0 {
			links = fmt.Sprintf("[%d Hubs](%s)", len(item.AbhilinksURLs), item.AbhilinksURLs[0])
		}
		fmt.Printf("| %d | [%s](%s) | %s | %s | %s | %s |\n", i+1, item.Title, item.URL, year, qual, item.URL, links)
	}
}

func renderCSV(response SearchResponse) {
	writer := csv.NewWriter(os.Stdout)
	defer writer.Flush()

	writer.Write([]string{"ID", "Title", "URL", "Year", "Quality", "PosterURL", "DownloadServersCount", "Source"})
	for _, item := range response.Results {
		year := ""
		if item.ReleaseYear != nil {
			year = *item.ReleaseYear
		}
		qual := ""
		if item.QualityBadge != nil {
			qual = *item.QualityBadge
		}
		poster := ""
		if item.PosterURL != nil {
			poster = *item.PosterURL
		}

		writer.Write([]string{
			strconv.Itoa(item.ID),
			item.Title,
			item.URL,
			year,
			qual,
			poster,
			strconv.Itoa(len(item.DownloadHubs)),
			item.Source,
		})
	}
}

// ── INTERACTIVE REPL MODE ─────────────────────────────────────────────────

// ── INTERACTIVE WIZARD CLI MODE ───────────────────────────────────────────

func isSeriesContent(title, pageURL string) bool {
	tLower := strings.ToLower(title)
	uLower := strings.ToLower(pageURL)
	keywords := []string{"season", "series", "k-drama", "episodes", "episode", "s01", "s02", "s03", "s04", "s05"}
	for _, kw := range keywords {
		if strings.Contains(tLower, kw) || strings.Contains(uLower, kw) {
			return true
		}
	}
	return false
}

func runMovieWizard(scanner *bufio.Scanner, client *http.Client, baseURL string, item *SearchResult) {
	fmt.Printf("%s\n🎬 Movie Selected: %s%s\n", ColorBold+ColorYellow, item.Title, ColorReset)
	fmt.Printf("%s⚡ Fetching available quality options & providers...%s\n", ColorCyan, ColorReset)

	ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
	resolveDeepDetails(ctx, client, item.URL, baseURL, item)
	cancel()

	if len(item.QualityGroups) == 0 {
		fmt.Printf("%sNo quality packages found for this movie.%s\n", ColorRed, ColorReset)
		return
	}

	for {
		fmt.Println(ColorBold + ColorCyan + "\n--- Select Video Quality / Resolution ---" + ColorReset)
		for i, qg := range item.QualityGroups {
			fmt.Printf("  [%d] %s (%d providers)\n", i+1, qg.Quality, len(qg.Providers))
		}
		fmt.Printf("%s\nSelect Quality (1-%d, 'b' for Back, 'm' for Menu): %s", ColorYellow, len(item.QualityGroups), ColorReset)
		if !scanner.Scan() {
			return
		}
		input := strings.TrimSpace(scanner.Text())
		if input == "b" || input == "back" || input == "m" || input == "menu" {
			return
		}
		if input == "q" || input == "exit" {
			os.Exit(0)
		}

		qIdx, err := strconv.Atoi(input)
		if err != nil || qIdx < 1 || qIdx > len(item.QualityGroups) {
			fmt.Printf("%sInvalid selection.%s\n", ColorRed, ColorReset)
			continue
		}

		selectedQG := item.QualityGroups[qIdx-1]

		for {
			fmt.Printf(ColorBold+ColorCyan+"\n--- Select Hosting Provider for [%s] ---\n"+ColorReset, selectedQG.Quality)
			for j, p := range selectedQG.Providers {
				fmt.Printf("  [%d] %s\n", j+1, p.Provider)
			}
			fmt.Printf("%s\nSelect Provider (1-%d, 'b' for Back, 'm' for Menu): %s", ColorYellow, len(selectedQG.Providers), ColorReset)
			if !scanner.Scan() {
				return
			}
			pInput := strings.TrimSpace(scanner.Text())
			if pInput == "b" || pInput == "back" {
				break
			}
			if pInput == "m" || pInput == "menu" {
				return
			}
			if pInput == "q" || pInput == "exit" {
				os.Exit(0)
			}

			pIdx, err := strconv.Atoi(pInput)
			if err != nil || pIdx < 1 || pIdx > len(selectedQG.Providers) {
				fmt.Printf("%sInvalid selection.%s\n", ColorRed, ColorReset)
				continue
			}

			selectedProv := selectedQG.Providers[pIdx-1]
			fmt.Printf(ColorBold+ColorGreen+"\n🎯 Direct CDN Download / Stream Links for [%s - %s]:\n"+ColorReset, selectedQG.Quality, selectedProv.Provider)
			fmt.Printf("   🔗 Provider Target: %s\n", selectedProv.URL)

			if len(selectedProv.DirectLinks) > 0 {
				for k, dl := range selectedProv.DirectLinks {
					fmt.Printf("   [%d] %s -> %s%s%s\n", k+1, dl.Label, ColorBold+ColorCyan, dl.URL, ColorReset)
				}
			} else {
				fmt.Printf("   [1] Direct Provider Link -> %s%s%s\n", ColorBold+ColorCyan, selectedProv.URL, ColorReset)
			}

			fmt.Printf("\n%s[b] Back to Providers | [m] Main Menu | [q] Exit%s\n", ColorGray, ColorReset)
		}
	}
}

func runSeriesWizard(scanner *bufio.Scanner, client *http.Client, baseURL string, item *SearchResult) {
	fmt.Printf("%s\n📺 TV/WEB-Series Selected: %s%s\n", ColorBold+ColorYellow, item.Title, ColorReset)
	fmt.Printf("%s⚡ Inspecting series seasons & episode packages...%s\n", ColorCyan, ColorReset)

	ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
	resolveDeepDetails(ctx, client, item.URL, baseURL, item)
	cancel()

	if len(item.QualityGroups) == 0 {
		fmt.Printf("%sNo episode packages found for this series.%s\n", ColorRed, ColorReset)
		return
	}

	var singleEpGroups []QualityGroup
	var batchZipGroups []QualityGroup

	for _, qg := range item.QualityGroups {
		if strings.Contains(strings.ToLower(qg.Quality), "episode") || strings.Contains(strings.ToLower(qg.Quality), "episodes") {
			singleEpGroups = append(singleEpGroups, qg)
		} else {
			batchZipGroups = append(batchZipGroups, qg)
		}
	}

	for {
		fmt.Println(ColorBold + ColorCyan + "\n--- Select Series Download Mode ---" + ColorReset)
		optNum := 1
		var modeOpts []string

		if len(singleEpGroups) > 0 {
			fmt.Printf("  [%d] Single Episode Downloads (%d episodes available)\n", optNum, len(singleEpGroups))
			modeOpts = append(modeOpts, "single")
			optNum++
		}
		if len(batchZipGroups) > 0 {
			fmt.Printf("  [%d] Full Season Batch / Zip Packages (%d batch packs available)\n", optNum, len(batchZipGroups))
			modeOpts = append(modeOpts, "batch")
			optNum++
		}

		if len(modeOpts) == 0 {
			runMovieWizard(scanner, client, baseURL, item)
			return
		}

		fmt.Printf("%s\nSelect Mode (1-%d, 'b' for Back, 'm' for Menu): %s", ColorYellow, len(modeOpts), ColorReset)
		if !scanner.Scan() {
			return
		}
		input := strings.TrimSpace(scanner.Text())
		if input == "b" || input == "back" || input == "m" || input == "menu" {
			return
		}
		if input == "q" || input == "exit" {
			os.Exit(0)
		}

		mIdx, err := strconv.Atoi(input)
		if err != nil || mIdx < 1 || mIdx > len(modeOpts) {
			fmt.Printf("%sInvalid selection.%s\n", ColorRed, ColorReset)
			continue
		}

		chosenMode := modeOpts[mIdx-1]

		if chosenMode == "single" {
			runGroupSelectionMenu(scanner, singleEpGroups, "Single Episode")
		} else if chosenMode == "batch" {
			runGroupSelectionMenu(scanner, batchZipGroups, "Full Season Batch / Zip")
		}
	}
}

func runGroupSelectionMenu(scanner *bufio.Scanner, groups []QualityGroup, modeTitle string) {
	for {
		fmt.Printf(ColorBold+ColorCyan+"\n--- Select %s Package ---\n"+ColorReset, modeTitle)
		for i, qg := range groups {
			fmt.Printf("  [%d] %s (%d providers)\n", i+1, qg.Quality, len(qg.Providers))
		}
		fmt.Printf("%s\nSelect Package (1-%d, 'b' for Back, 'm' for Menu): %s", ColorYellow, len(groups), ColorReset)
		if !scanner.Scan() {
			return
		}
		input := strings.TrimSpace(scanner.Text())
		if input == "b" || input == "back" {
			return
		}
		if input == "m" || input == "menu" {
			return
		}
		if input == "q" || input == "exit" {
			os.Exit(0)
		}

		qIdx, err := strconv.Atoi(input)
		if err != nil || qIdx < 1 || qIdx > len(groups) {
			fmt.Printf("%sInvalid selection.%s\n", ColorRed, ColorReset)
			continue
		}

		selectedQG := groups[qIdx-1]

		for {
			fmt.Printf(ColorBold+ColorCyan+"\n--- Select Hosting Provider for [%s] ---\n"+ColorReset, selectedQG.Quality)
			for j, p := range selectedQG.Providers {
				fmt.Printf("  [%d] %s\n", j+1, p.Provider)
			}
			fmt.Printf("%s\nSelect Provider (1-%d, 'b' for Back, 'm' for Menu): %s", ColorYellow, len(selectedQG.Providers), ColorReset)
			if !scanner.Scan() {
				return
			}
			pInput := strings.TrimSpace(scanner.Text())
			if pInput == "b" || pInput == "back" {
				break
			}
			if pInput == "m" || pInput == "menu" {
				return
			}
			if pInput == "q" || pInput == "exit" {
				os.Exit(0)
			}

			pIdx, err := strconv.Atoi(pInput)
			if err != nil || pIdx < 1 || pIdx > len(selectedQG.Providers) {
				fmt.Printf("%sInvalid selection.%s\n", ColorRed, ColorReset)
				continue
			}

			selectedProv := selectedQG.Providers[pIdx-1]
			fmt.Printf(ColorBold+ColorGreen+"\n🎯 Direct CDN Download / Stream Links for [%s - %s]:\n"+ColorReset, selectedQG.Quality, selectedProv.Provider)
			fmt.Printf("   🔗 Provider Target: %s\n", selectedProv.URL)

			if len(selectedProv.DirectLinks) > 0 {
				for k, dl := range selectedProv.DirectLinks {
					fmt.Printf("   [%d] %s -> %s%s%s\n", k+1, dl.Label, ColorBold+ColorCyan, dl.URL, ColorReset)
				}
			} else {
				fmt.Printf("   [1] Direct Provider Link -> %s%s%s\n", ColorBold+ColorCyan, selectedProv.URL, ColorReset)
			}

			fmt.Printf("\n%s[b] Back to Providers | [m] Main Menu | [q] Exit%s\n", ColorGray, ColorReset)
		}
	}
}

func runInteractiveMode(client *http.Client, baseURL string, initialLimit int, initialDeep bool) {
	scanner := bufio.NewScanner(os.Stdin)
	limit := initialLimit

	fmt.Println(ColorBold + ColorCyan + "=========================================================================")
	fmt.Println("🎬 MoviesHunt Interactive Live Search & CDN Direct Link Resolver CLI")
	fmt.Println("=========================================================================" + ColorReset)
	fmt.Println(ColorYellow + "Commands:" + ColorReset)
	fmt.Println("  <query>       : Search for movies or web series (e.g. 'Pushpa', 'Deadpool')")
	fmt.Println("  <number>      : Select result item by index (e.g. '1', '2')")
	fmt.Println("  limit <n>     : Set max search results (e.g. 'limit 5')")
	fmt.Println("  clear         : Clear terminal screen")
	fmt.Println("  help / ?      : Show this help menu")
	fmt.Println("  q / exit      : Exit interactive CLI")
	fmt.Println(ColorGray + "-------------------------------------------------------------------------" + ColorReset)

	var lastResults []SearchResult

	for {
		fmt.Printf("%s%smovieshunt [Limit:%d]> %s", ColorBold, ColorYellow, limit, ColorReset)
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		lowerLine := strings.ToLower(line)

		if lowerLine == "q" || lowerLine == "exit" || lowerLine == "quit" {
			fmt.Println(ColorCyan + "Exiting MoviesHunt Interactive CLI. Goodbye! 👋" + ColorReset)
			break
		}

		if lowerLine == "help" || lowerLine == "?" {
			fmt.Println(ColorYellow + "\nInteractive CLI Help & Commands:" + ColorReset)
			fmt.Println("  <query>       : Search for movies or web series")
			fmt.Println("  <number>      : Select result item index (1..N)")
			fmt.Println("  limit <n>     : Change max search results count")
			fmt.Println("  clear         : Clear screen")
			fmt.Println("  q / exit      : Quit CLI")
			continue
		}

		if lowerLine == "clear" {
			fmt.Print("\033[H\033[2J")
			continue
		}

		if strings.HasPrefix(lowerLine, "limit ") {
			parts := strings.Fields(line)
			if len(parts) >= 2 {
				if n, err := strconv.Atoi(parts[1]); err == nil && n > 0 {
					limit = n
					fmt.Printf("%sResult limit updated to %d%s\n", ColorCyan, limit, ColorReset)
					continue
				}
			}
			fmt.Printf("%sInvalid limit value. Usage: limit 5%s\n", ColorRed, ColorReset)
			continue
		}

		if idx, err := strconv.Atoi(line); err == nil && len(lastResults) > 0 {
			if idx < 1 || idx > len(lastResults) {
				fmt.Printf("%sInvalid result index. Choose between 1 and %d%s\n", ColorRed, len(lastResults), ColorReset)
				continue
			}
			item := &lastResults[idx-1]
			if isSeriesContent(item.Title, item.URL) {
				runSeriesWizard(scanner, client, baseURL, item)
			} else {
				runMovieWizard(scanner, client, baseURL, item)
			}
			continue
		}

		fmt.Printf("%s\nSearching MoviesHunt for '%s'...%s\n", ColorCyan, line, ColorReset)
		ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
		results, err := searchMovieshuntParallel(ctx, client, baseURL, line, limit, false)
		cancel()

		if err != nil {
			fmt.Printf("%sSearch Error: %v%s\n", ColorRed, err, ColorReset)
			continue
		}

		if len(results) == 0 {
			fmt.Printf("%sNo results found for '%s'. Try another search term.%s\n", ColorRed, line, ColorReset)
			continue
		}

		lastResults = results
		resp := SearchResponse{
			Query:        line,
			BaseURL:      baseURL,
			TotalResults: len(results),
			FetchedAt:    time.Now().Format(time.RFC3339),
			Results:      results,
		}
		renderSearchResultsList(resp)
		fmt.Printf("%s👉 Enter result number (1-%d) to select item & launch wizard menu:%s\n", ColorBold+ColorGreen, len(results), ColorReset)
	}
}

func renderSearchResultsList(response SearchResponse) {
	fmt.Println(ColorBold + ColorCyan + "=========================================================================")
	fmt.Printf("🔍 MoviesHunt Search Results for: '%s' (%d found)\n", response.Query, response.TotalResults)
	fmt.Printf("🌐 Base URL: %s | Timestamp: %s\n", response.BaseURL, response.FetchedAt)
	fmt.Println("=========================================================================" + ColorReset)

	for i, item := range response.Results {
		fmt.Printf("\n%s[%d] %s%s\n", ColorBold+ColorYellow, i+1, item.Title, ColorReset)
		fmt.Printf("    🔗 Link: %s\n", item.URL)

		metaParts := []string{}
		if item.ReleaseYear != nil {
			metaParts = append(metaParts, fmt.Sprintf("📅 Year: %s", *item.ReleaseYear))
		}
		if item.QualityBadge != nil {
			metaParts = append(metaParts, fmt.Sprintf("🏷️  Quality: %s", *item.QualityBadge))
		}
		if len(item.AudioLanguages) > 0 {
			metaParts = append(metaParts, fmt.Sprintf("🔊 Audio: %s", strings.Join(item.AudioLanguages, ", ")))
		}
		if len(metaParts) > 0 {
			fmt.Printf("    %s\n", strings.Join(metaParts, " | "))
		}
		if len(item.FileSizes) > 0 {
			fmt.Printf("    📦 Available Sizes: %s\n", strings.Join(item.FileSizes, ", "))
		}
	}
	fmt.Println(ColorBold + ColorCyan + "\n=========================================================================" + ColorReset)
}

// ── MAIN ENTRY POINT ──────────────────────────────────────────────────────

func main() {
	queryFlag := flag.String("query", "", "Search query term (e.g. -query 'Deadpool')")
	shortQueryFlag := flag.String("q", "", "Search query term (shorthand)")
	postIDFlag := flag.String("id", "", "Directly resolve Post ID or Post URL")
	limitFlag := flag.Int("limit", 10, "Maximum number of search results")
	baseURLFlag := flag.String("base-url", DefaultBaseURL, "Target site base URL")
	deepFlag := flag.Bool("deep", false, "Deep resolve post detail page, Abhilinks & HubCloud for direct CDN download links")
	shortDeepFlag := flag.Bool("d", false, "Deep resolve (shorthand)")
	interactiveFlag := flag.Bool("interactive", false, "Start interactive REPL terminal search mode")
	shortInteractiveFlag := flag.Bool("i", false, "Interactive mode (shorthand)")

	// Output format flags
	jsonFlag := flag.Bool("json", false, "Output formatted JSON payload")
	tableFlag := flag.Bool("table", false, "Output ASCII table layout")
	mdFlag := flag.Bool("markdown", false, "Output Markdown table layout")
	shortMdFlag := flag.Bool("md", false, "Output Markdown (shorthand)")
	csvFlag := flag.Bool("csv", false, "Output CSV format")
	compactFlag := flag.Bool("compact", false, "Output compact single-line format")

	// Filter flags
	yearFlag := flag.String("year", "", "Filter results by release year")
	qualityFlag := flag.String("quality", "", "Filter results by quality badge")
	audioFlag := flag.String("audio", "", "Filter results by audio language")

	flag.Parse()

	baseURL := *baseURLFlag
	deep := *deepFlag || *shortDeepFlag
	interactive := *interactiveFlag || *shortInteractiveFlag
	markdown := *mdFlag || *shortMdFlag

	client := &http.Client{
		Timeout: HTTPTimeout,
	}

	if interactive {
		runInteractiveMode(client, baseURL, *limitFlag, deep)
		return
	}

	if *postIDFlag != "" {
		ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
		item, err := fetchSinglePostByIDOrURL(ctx, client, baseURL, *postIDFlag, true)
		cancel()

		if err != nil {
			log.Fatalf("Resolver Error: %v", err)
		}

		resp := SearchResponse{
			Query:        fmt.Sprintf("Direct ID/URL Lookup [%s]", *postIDFlag),
			BaseURL:      baseURL,
			TotalResults: 1,
			FetchedAt:    time.Now().Format(time.RFC3339),
			Results:      []SearchResult{*item},
		}

		if *jsonFlag {
			b, _ := json.MarshalIndent(resp, "", "  ")
			fmt.Println(string(b))
			return
		}
		renderCards(resp)
		return
	}

	query := *queryFlag
	if query == "" {
		query = *shortQueryFlag
	}

	if query == "" {
		runInteractiveMode(client, baseURL, *limitFlag, deep)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
	defer cancel()

	results, err := searchMovieshuntParallel(ctx, client, baseURL, query, *limitFlag, deep)
	if err != nil {
		log.Fatalf("%sSearch Error: %v%s\n", ColorRed, err, ColorReset)
	}

	results = filterResults(results, *yearFlag, *qualityFlag, *audioFlag)

	response := SearchResponse{
		Query:        query,
		BaseURL:      baseURL,
		TotalResults: len(results),
		FetchedAt:    time.Now().Format(time.RFC3339),
		Results:      results,
	}

	if *jsonFlag {
		jsonBytes, err := json.MarshalIndent(response, "", "  ")
		if err != nil {
			log.Fatalf("JSON Encode Error: %v", err)
		}
		fmt.Println(string(jsonBytes))
		return
	}

	if *tableFlag {
		renderTable(response)
		return
	}

	if markdown {
		renderMarkdown(response)
		return
	}

	if *csvFlag {
		renderCSV(response)
		return
	}

	if *compactFlag {
		renderCompact(response)
		return
	}

	renderCards(response)
}
