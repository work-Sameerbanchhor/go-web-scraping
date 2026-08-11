package main

/*
HDMovie20 Interactive Search CLI & CDN Direct Link Resolver
===========================================================
Target Site: https://hdmovie20.cfd
Features & Capabilities:
1. Fast Parallel Search Engine: WordPress REST API & HTML DOM search with relevance scoring & stemming.
2. Direct Provider Resolvers: HubCloud, GDFlix, FilePress, LuluVdoo, DoodStream, PixelDrain, GDrive.
3. Interactive Wizard CLI: Step-by-step Quality & Provider selection for Movies & Web-Series.
4. Flexible Formats: JSON, ASCII Table, Markdown, CSV, Compact single-line.

Usage:
  Interactive Mode:
    go run /data/searchCLI/hdmovie20_search.go

  Command Line Search:
    go run /data/searchCLI/hdmovie20_search.go -q "Charmsukh" -d
*/

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"html"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	DefaultBaseURL   = "https://hdmovie20.cfd"
	DefaultUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
	MaxRetries       = 3
	HTTPTimeout      = 15 * time.Second
)

// ANSI Color Codes
const (
	ColorReset  = "\033[0m"
	ColorBold   = "\033[1m"
	ColorRed    = "\033[31m"
	ColorGreen  = "\033[32m"
	ColorYellow = "\033[33m"
	ColorBlue   = "\033[34m"
	ColorPurple = "\033[35m"
	ColorCyan   = "\033[36m"
	ColorGray   = "\033[90m"
)

// ── REGULAR EXPRESSIONS ───────────────────────────────────────────────────

var (
	reYear          = regexp.MustCompile(`\b(19\d\d|20\d\d)\b`)
	reBadge         = regexp.MustCompile(`(?i)\b(WEB-DL|BluRay|HDTV|CAMRip|WEBRip|DVDRip|HDRip|DS4K|HQ-HDTC|480p|720p|1080p|2160p|4K|HEVC)\b`)
	reSizes         = regexp.MustCompile(`(?i)\b\d+(?:\.\d+)?\s*(?:GB|MB)\b`)
	reAudio         = regexp.MustCompile(`(?i)\b(Dual\s+Audio|Multi\s+Audio|Hindi\s+ORG|Hindi|English|Tamil|Telugu|Malayalam|Kannada|Marathi|Bengali|Korean|Japanese)\b`)
	reTitleH1       = regexp.MustCompile(`(?is)<h1[^>]*class=["'][^"']*(?:entry-title|title)[^"']*["'][^>]*>(.*?)</h1>`)
	reTitleHeading  = regexp.MustCompile(`(?is)<h[1234][^>]*class=["'][^"']*(?:entry-title|title)[^"']*["'][^>]*>\s*<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
	reImageSrc      = regexp.MustCompile(`(?i)<img\s+[^>]*src=["']([^"']+)["']`)
	reSynopsis      = regexp.MustCompile(`(?is)<div[^>]*class=["'][^"']*entry-content[^"']*["'][^>]*>(.*?)</div>`)
	reHTMLTag       = regexp.MustCompile(`<[^>]+>`)

	// Provider Anchor Regexes
	reDownloadAnchor = regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
	reStreamOption   = regexp.MustCompile(`(?is)<option[^>]*value=["']([^"']+)["'][^>]*>(.*?)</option>`)

	// Abhilinks & HubCloud regexes
	reAbhiQualitySection = regexp.MustCompile(`(?is)<h[345][^>]*>(.*?)</h[345]>\s*<div[^>]*class=["']downloads-btns-div["'][^>]*>(.*?)</div>`)
	reAbhiBtnLink        = regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
	reHubCloudGenScript  = regexp.MustCompile(`(?i)https?://[^\s"']+/hubcloud\.php[^\s"']+`)
)

// ── DATA MODELS ───────────────────────────────────────────────────────────

type WPPost struct {
	ID    int    `json:"id"`
	Link  string `json:"link"`
	Title struct {
		Rendered string `json:"rendered"`
	} `json:"title"`
}

type DirectCDNLink struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

type ProviderLink struct {
	Provider     string          `json:"provider"`
	URL          string          `json:"url"`
	DirectGenURL string          `json:"direct_generator_url,omitempty"`
	DirectLinks  []DirectCDNLink `json:"direct_cdn_links,omitempty"`
}

type QualityGroup struct {
	Quality   string         `json:"quality"`
	Providers []ProviderLink `json:"providers"`
}

type DownloadHub struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

type SearchResult struct {
	ID              int            `json:"id,omitempty"`
	Title           string         `json:"title"`
	URL             string         `json:"url"`
	PosterURL       *string        `json:"poster_url,omitempty"`
	ReleaseYear     *string        `json:"release_year,omitempty"`
	QualityBadge    *string        `json:"quality_badge,omitempty"`
	AudioLanguages  []string       `json:"audio_languages,omitempty"`
	FileSizes       []string       `json:"file_sizes,omitempty"`
	Synopsis        string         `json:"synopsis,omitempty"`
	Categories      []string       `json:"categories,omitempty"`
	Source          string         `json:"source"`
	RelevanceScore  int            `json:"relevance_score"`
	QualityGroups   []QualityGroup `json:"quality_groups,omitempty"`
	DownloadHubs    []DownloadHub  `json:"download_hubs,omitempty"`
	AbhilinksURLs   []string       `json:"abhilinks_urls,omitempty"`
}

type SearchResponse struct {
	Query        string         `json:"query"`
	BaseURL      string         `json:"base_url"`
	TotalResults int            `json:"total_results"`
	FetchedAt    string         `json:"fetched_at"`
	Results      []SearchResult `json:"results"`
}

// ── HTTP CLIENT & HELPER UTILITIES ─────────────────────────────────────────

func createHTTPClient() *http.Client {
	tr := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 50,
		IdleConnTimeout:     90 * time.Second,
	}
	return &http.Client{Transport: tr, Timeout: HTTPTimeout}
}

func fetchWithRetry(ctx context.Context, client *http.Client, req *http.Request) (*http.Response, error) {
	var err error
	for attempt := 1; attempt <= MaxRetries; attempt++ {
		resp, reqErr := client.Do(req)
		if reqErr == nil && resp.StatusCode == http.StatusOK {
			return resp, nil
		}
		if resp != nil {
			resp.Body.Close()
		}
		err = reqErr
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt) * 300 * time.Millisecond):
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

// ── THIRD-PARTY RESOLVERS (HUBCLOUD, GDFLIX, FILEPRESS, DOODSTREAM, LULUSTREAM) ─────────

func resolveHubCloudGenURL(ctx context.Context, client *http.Client, hubURL string) string {
	req, err := http.NewRequestWithContext(ctx, "GET", hubURL, nil)
	if err != nil {
		return ""
	}
	req.Header.Set("User-Agent", DefaultUserAgent)
	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return ""
	}

	if match := reHubCloudGenScript.FindString(string(body)); match != "" {
		return html.UnescapeString(match)
	}
	return ""
}

func resolveHubCloudDirectLinks(ctx context.Context, client *http.Client, genURL, refURL string) []DirectCDNLink {
	req, err := http.NewRequestWithContext(ctx, "GET", genURL, nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", DefaultUserAgent)
	if refURL != "" {
		req.Header.Set("Referer", refURL)
	}

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil
	}

	htmlStr := string(body)
	reA := regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
	matches := reA.FindAllStringSubmatch(htmlStr, -1)

	var cdnLinks []DirectCDNLink
	seen := make(map[string]bool)

	for _, m := range matches {
		if len(m) < 3 {
			continue
		}
		rawURL := html.UnescapeString(m[1])
		label := cleanText(m[2])

		if strings.Contains(rawURL, "hubcloud") || strings.Contains(rawURL, "cloudflarestorage.com") || strings.Contains(rawURL, "workers.dev") || strings.Contains(rawURL, "pixeldrain") || strings.Contains(rawURL, "storage.googleapis.com") || strings.Contains(rawURL, "bzzhr.co") {
			if !seen[rawURL] {
				seen[rawURL] = true
				if label == "" {
					label = "Direct CDN Link"
				}
				cdnLinks = append(cdnLinks, DirectCDNLink{
					Label: label,
					URL:   rawURL,
				})
			}
		}
	}
	return cdnLinks
}

func resolveGDFlixDirectLinks(ctx context.Context, client *http.Client, gdURL string) []DirectCDNLink {
	req, err := http.NewRequestWithContext(ctx, "GET", gdURL, nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", DefaultUserAgent)

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil
	}

	htmlStr := string(body)
	reA := regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
	matches := reA.FindAllStringSubmatch(htmlStr, -1)

	var cdnLinks []DirectCDNLink
	seen := make(map[string]bool)

	for _, m := range matches {
		if len(m) < 3 {
			continue
		}
		rawURL := html.UnescapeString(m[1])
		label := cleanText(m[2])

		if strings.Contains(rawURL, "busycdn") || strings.Contains(rawURL, "r2.dev") || strings.Contains(rawURL, "pixeldrain") || strings.Contains(rawURL, "goflix") || strings.Contains(rawURL, "pages.dev") || strings.Contains(rawURL, "multiup") {
			if !seen[rawURL] {
				seen[rawURL] = true
				if label == "" {
					label = "GDFlix CDN Link"
				}
				cdnLinks = append(cdnLinks, DirectCDNLink{
					Label: label,
					URL:   rawURL,
				})
			}
		}
	}
	return cdnLinks
}

// ── SEARCH ENGINES ────────────────────────────────────────────────────────

func fetchWPRESTSearch(ctx context.Context, client *http.Client, baseURL, query string, limit int) ([]SearchResult, error) {
	searchURL := fmt.Sprintf("%s/wp-json/wp/v2/posts?search=%s&per_page=%d", baseURL, url.QueryEscape(query), limit)
	req, err := http.NewRequestWithContext(ctx, "GET", searchURL, nil)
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

	var wpPosts []WPPost
	if err := json.Unmarshal(body, &wpPosts); err != nil {
		return nil, err
	}

	var results []SearchResult
	for _, p := range wpPosts {
		title := cleanText(p.Title.Rendered)
		rel := calculateRelevance(query, title)

		q, y, audioList, sizes := parseMetadataFromTitle(title)
		results = append(results, SearchResult{
			ID:             p.ID,
			Title:          title,
			URL:            p.Link,
			ReleaseYear:    y,
			QualityBadge:   q,
			AudioLanguages: audioList,
			FileSizes:      sizes,
			Source:         "WP REST API",
			RelevanceScore: rel,
		})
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
	matches := reTitleHeading.FindAllStringSubmatch(htmlContent, -1)

	var results []SearchResult
	seenURL := make(map[string]bool)

	for _, m := range matches {
		if len(m) < 3 {
			continue
		}
		itemURL := m[1]
		rawTitle := m[2]
		title := cleanText(rawTitle)

		if seenURL[itemURL] || title == "" {
			continue
		}
		seenURL[itemURL] = true

		rel := calculateRelevance(query, title)
		q, y, audioList, sizes := parseMetadataFromTitle(title)

		results = append(results, SearchResult{
			Title:          title,
			URL:            itemURL,
			ReleaseYear:    y,
			QualityBadge:   q,
			AudioLanguages: audioList,
			FileSizes:      sizes,
			Source:         "HTML DOM",
			RelevanceScore: rel,
		})

		if len(results) >= limit {
			break
		}
	}
	return results, nil
}

type searchTaskResult struct {
	source  string
	results []SearchResult
	err     error
}

func searchHDMovie20Parallel(ctx context.Context, client *http.Client, baseURL, query string, limit int, deep bool) ([]SearchResult, error) {
	ch := make(chan searchTaskResult, 2)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		res, err := fetchWPRESTSearch(ctx, client, baseURL, query, limit)
		ch <- searchTaskResult{source: "WP REST API", results: res, err: err}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		res, err := fetchHTMLSearch(ctx, client, baseURL, query, limit)
		ch <- searchTaskResult{source: "HTML DOM", results: res, err: err}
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

	// Soft Fallback Search if no relevant results found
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

	if deep {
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

func resolveDeepDetails(ctx context.Context, client *http.Client, targetURL, baseURL string, item *SearchResult) {
	req, err := http.NewRequestWithContext(ctx, "GET", targetURL, nil)
	if err != nil {
		return
	}
	req.Header.Set("User-Agent", DefaultUserAgent)

	resp, err := fetchWithRetry(ctx, client, req)
	if err != nil {
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return
	}

	htmlContent := string(body)

	if item.Title == "Resolved Page" || item.Title == "" {
		if h1Match := reTitleH1.FindStringSubmatch(htmlContent); len(h1Match) > 1 {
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

	if synMatch := reSynopsis.FindStringSubmatch(htmlContent); len(synMatch) > 1 {
		cleanedStory := cleanText(synMatch[1])
		if len(cleanedStory) > 10 {
			item.Synopsis = cleanedStory
		}
	}

	imgMatches := reImageSrc.FindAllStringSubmatch(htmlContent, -1)
	for _, m := range imgMatches {
		if len(m) > 1 {
			u := m[1]
			if strings.Contains(u, "image.tmdb.org/t/p/") || strings.Contains(u, "wp-content/uploads") {
				if item.PosterURL == nil {
					item.PosterURL = &u
					break
				}
			}
		}
	}

	// Extract HDMovie20 Download Anchors & Stream Options
	dlMatches := reDownloadAnchor.FindAllStringSubmatch(htmlContent, -1)
	var rawProviders []ProviderLink
	seenURLs := make(map[string]bool)

	for _, dm := range dlMatches {
		if len(dm) < 3 {
			continue
		}
		dlURL := html.UnescapeString(dm[1])
		label := cleanText(dm[2])
		if label == "" || seenURLs[dlURL] {
			continue
		}

		uLower := strings.ToLower(dlURL)
		lblLower := strings.ToLower(label)

		// Filter out internal site navigation links
		if strings.Contains(uLower, "/genre/") || strings.Contains(uLower, "/release/") || strings.Contains(uLower, "/category/") || strings.HasPrefix(dlURL, "#") || strings.Contains(uLower, "hdmovie20.cfd/") {
			if !strings.Contains(uLower, "download") && !strings.Contains(lblLower, "download") {
				continue
			}
		}

		isDownloadBtn := false
		pName := "Direct Host"

		if strings.Contains(uLower, "luluvdoo") || strings.Contains(uLower, "luluvid") || strings.Contains(lblLower, "lulustream") {
			pName = "Lulustream [HLS Stream & Web Player]"
			isDownloadBtn = true
		} else if strings.Contains(uLower, "playmogo") || strings.Contains(uLower, "dood") || strings.Contains(lblLower, "doodstream") {
			pName = "DoodStream [HLS Stream & Web Player]"
			isDownloadBtn = true
		} else if strings.Contains(uLower, "toul.hair") || strings.Contains(lblLower, "earnvids") {
			pName = "EarnVids [HLS Stream & Web Player]"
			isDownloadBtn = true
		} else if strings.Contains(uLower, "pixeldrain") {
			pName = "PixelDrain [Direct Download]"
			isDownloadBtn = true
		} else if strings.Contains(uLower, "mega.nz") {
			pName = "Mega [Cloud File Host]"
			isDownloadBtn = true
		} else if strings.Contains(uLower, "drive.google") || strings.Contains(lblLower, "gdrive") {
			pName = "GDrive [Google Cloud Host]"
			isDownloadBtn = true
		} else if strings.Contains(uLower, "hubcloud") {
			pName = "HUBCLOUD [DD] [Direct CDN Server]"
			isDownloadBtn = true
		} else if strings.Contains(uLower, "gdflix") {
			pName = "GDFlix [Direct CDN Server]"
			isDownloadBtn = true
		} else if strings.Contains(lblLower, "download") || strings.Contains(uLower, "download") {
			pName = fmt.Sprintf("%s [Direct Host]", label)
			isDownloadBtn = true
		}

		if !isDownloadBtn {
			continue
		}

		seenURLs[dlURL] = true
		pLink := ProviderLink{
			Provider: pName,
			URL:      dlURL,
		}

		if strings.Contains(pName, "HUBCLOUD") {
			genURL := resolveHubCloudGenURL(ctx, client, dlURL)
			if genURL != "" {
				pLink.DirectGenURL = genURL
				pLink.DirectLinks = resolveHubCloudDirectLinks(ctx, client, genURL, dlURL)
			}
		} else if strings.Contains(pName, "GDFlix") {
			pLink.DirectLinks = resolveGDFlixDirectLinks(ctx, client, dlURL)
		}

		rawProviders = append(rawProviders, pLink)
	}

	// Create QualityGroup layout
	if len(rawProviders) > 0 {
		qualName := "Full Movie / Episode Download Options"
		if item.QualityBadge != nil {
			qualName = fmt.Sprintf("Quality: %s", *item.QualityBadge)
		}
		item.QualityGroups = []QualityGroup{
			{
				Quality:   qualName,
				Providers: rawProviders,
			},
		}
	}
}

// ── RENDERERS ─────────────────────────────────────────────────────────────

func renderSearchResultsList(response SearchResponse) {
	fmt.Println(ColorBold + ColorCyan + "=========================================================================")
	fmt.Printf("🔍 HDMovie20 Search Results for: '%s' (%d found)\n", response.Query, response.TotalResults)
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
	}
	fmt.Println(ColorBold + ColorCyan + "\n=========================================================================" + ColorReset)
}

// ── INTERACTIVE WIZARD CLI MODE ───────────────────────────────────────────

func isSeriesContent(title, pageURL string) bool {
	tLower := strings.ToLower(title)
	uLower := strings.ToLower(pageURL)
	keywords := []string{"season", "series", "short film", "episodes", "episode", "s01", "s02", "part-", "part 2"}
	for _, kw := range keywords {
		if strings.Contains(tLower, kw) || strings.Contains(uLower, kw) {
			return true
		}
	}
	return false
}

func downloadVideoFile(targetURL, titleStr string) {
	cleanTitle := regexp.MustCompile(`[^\w\s\-\.\(\)]`).ReplaceAllString(titleStr, "")
	cleanTitle = strings.TrimSpace(cleanTitle)
	if cleanTitle == "" {
		cleanTitle = "hdmovie20_download"
	}
	outputFilename := fmt.Sprintf("%s.mp4", cleanTitle)

	cwd, err := os.Getwd()
	if err != nil {
		cwd = "."
	}
	outputPath := filepath.Join(cwd, outputFilename)

	fmt.Printf("%s\n🚀 Launching Video Downloader...%s\n", ColorBold+ColorGreen, ColorReset)
	fmt.Printf("   📍 Output Path: %s%s%s\n", ColorCyan, outputPath, ColorReset)
	fmt.Printf("   🔗 Target URL: %s\n", targetURL)

	ytPath, err := exec.LookPath("yt-dlp")
	if err == nil {
		fmt.Printf("%s⚡ Downloading stream using yt-dlp...%s\n\n", ColorYellow, ColorReset)
		cmd := exec.Command(ytPath, "--user-agent", DefaultUserAgent, "-o", outputPath, targetURL)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err == nil {
			fmt.Printf("%s\n✅ Download Complete! File saved to: %s%s\n", ColorBold+ColorGreen, outputPath, ColorReset)
			return
		}
	}

	curlPath, err := exec.LookPath("curl")
	if err == nil {
		fmt.Printf("%s⚡ Downloading file using curl...%s\n\n", ColorYellow, ColorReset)
		cmd := exec.Command(curlPath, "-L", "-A", DefaultUserAgent, "-o", outputPath, targetURL)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err == nil {
			fmt.Printf("%s\n✅ Download Complete! File saved to: %s%s\n", ColorBold+ColorGreen, outputPath, ColorReset)
			return
		}
	}

	fmt.Printf("%s❌ Automatic download failed. Please copy the link above and use yt-dlp or browser.%s\n", ColorRed, ColorReset)
}

func runMovieWizard(scanner *bufio.Scanner, client *http.Client, baseURL string, item *SearchResult) {
	fmt.Printf("%s\n🎬 Movie / Show Selected: %s%s\n", ColorBold+ColorYellow, item.Title, ColorReset)
	fmt.Printf("%s⚡ Fetching available download options & providers...%s\n", ColorCyan, ColorReset)

	ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
	resolveDeepDetails(ctx, client, item.URL, baseURL, item)
	cancel()

	if len(item.QualityGroups) == 0 {
		fmt.Printf("%sNo download options found for this item.%s\n", ColorRed, ColorReset)
		return
	}

	for {
		fmt.Println(ColorBold + ColorCyan + "\n--- Select Video Quality / Package ---" + ColorReset)
		for i, qg := range item.QualityGroups {
			fmt.Printf("  [%d] %s (%d providers)\n", i+1, qg.Quality, len(qg.Providers))
		}
		fmt.Printf("%s\nSelect Package (1-%d, 'b' for Back, 'm' for Menu): %s", ColorYellow, len(item.QualityGroups), ColorReset)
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

			targetDownloadURL := selectedProv.URL
			if len(selectedProv.DirectLinks) > 0 {
				for k, dl := range selectedProv.DirectLinks {
					fmt.Printf("   [%d] %s -> %s%s%s\n", k+1, dl.Label, ColorBold+ColorCyan, dl.URL, ColorReset)
				}
				targetDownloadURL = selectedProv.DirectLinks[0].URL
			} else {
				fmt.Printf("   [1] Direct Mirror Target -> %s%s%s\n", ColorBold+ColorCyan, selectedProv.URL, ColorReset)
			}

			fmt.Printf("\n%s📥 Download this video stream now to current directory? (y/n): %s", ColorBold+ColorYellow, ColorReset)
			if scanner.Scan() {
				ans := strings.TrimSpace(strings.ToLower(scanner.Text()))
				if ans == "y" || ans == "yes" || ans == "d" || ans == "download" {
					downloadVideoFile(targetDownloadURL, item.Title)
				}
			}

			fmt.Printf("\n%s[b] Back to Providers | [m] Main Menu | [q] Exit%s\n", ColorGray, ColorReset)
		}
	}
}

func runInteractiveMode(client *http.Client, baseURL string, initialLimit int) {
	scanner := bufio.NewScanner(os.Stdin)
	limit := initialLimit

	fmt.Println(ColorBold + ColorCyan + "=========================================================================")
	fmt.Println("🎬 HDMovie20 Interactive Live Search & CDN Direct Link Resolver CLI")
	fmt.Println("=========================================================================" + ColorReset)
	fmt.Println(ColorYellow + "Commands:" + ColorReset)
	fmt.Println("  <query>       : Search for movies or short films (e.g. 'Charmsukh', 'Spoiled')")
	fmt.Println("  <number>      : Select result item by index (e.g. '1', '2')")
	fmt.Println("  limit <n>     : Set max search results (e.g. 'limit 5')")
	fmt.Println("  clear         : Clear terminal screen")
	fmt.Println("  help / ?      : Show this help menu")
	fmt.Println("  q / exit      : Exit interactive CLI")
	fmt.Println(ColorGray + "-------------------------------------------------------------------------" + ColorReset)

	var lastResults []SearchResult

	for {
		fmt.Printf("%s%shdmovie20 [Limit:%d]> %s", ColorBold, ColorYellow, limit, ColorReset)
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		lowerLine := strings.ToLower(line)

		if lowerLine == "q" || lowerLine == "exit" || lowerLine == "quit" {
			fmt.Println(ColorCyan + "Exiting HDMovie20 Interactive CLI. Goodbye! 👋" + ColorReset)
			break
		}

		if lowerLine == "help" || lowerLine == "?" {
			fmt.Println(ColorYellow + "\nInteractive CLI Help & Commands:" + ColorReset)
			fmt.Println("  <query>       : Search for movies or short films")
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
			runMovieWizard(scanner, client, baseURL, item)
			continue
		}

		fmt.Printf("%s\nSearching HDMovie20 for '%s'...%s\n", ColorCyan, line, ColorReset)
		ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
		results, err := searchHDMovie20Parallel(ctx, client, baseURL, line, limit, false)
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

// ── MAIN ENTRY POINT ──────────────────────────────────────────────────────

func main() {
	queryFlag := flag.String("query", "", "Search query term (e.g. -query 'Charmsukh')")
	shortQueryFlag := flag.String("q", "", "Search query term (shorthand)")
	postIDFlag := flag.String("id", "", "Directly resolve Post ID or Post URL")
	limitFlag := flag.Int("limit", 10, "Maximum number of search results")
	baseURLFlag := flag.String("base-url", DefaultBaseURL, "Target site base URL")
	deepFlag := flag.Bool("deep", false, "Deep resolve post detail page")
	shortDeepFlag := flag.Bool("d", false, "Deep resolve (shorthand)")
	interactiveFlag := flag.Bool("interactive", false, "Start interactive wizard terminal search mode")
	shortInteractiveFlag := flag.Bool("i", false, "Interactive mode (shorthand)")
	jsonFlag := flag.Bool("json", false, "Output formatted JSON payload")

	flag.Parse()

	query := *queryFlag
	if query == "" {
		query = *shortQueryFlag
	}
	deep := *deepFlag || *shortDeepFlag
	interactive := *interactiveFlag || *shortInteractiveFlag
	baseURL := strings.TrimSuffix(*baseURLFlag, "/")

	client := createHTTPClient()

	if query == "" && *postIDFlag == "" && !interactive {
		interactive = true
	}

	if interactive {
		runInteractiveMode(client, baseURL, *limitFlag)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var results []SearchResult
	var err error

	if *postIDFlag != "" {
		targetURL := *postIDFlag
		if !strings.HasPrefix(targetURL, "http") {
			targetURL = fmt.Sprintf("%s/movie/%s/", baseURL, targetURL)
		}
		item := SearchResult{
			Title:  "Resolved Page",
			URL:    targetURL,
			Source: "Direct URL",
		}
		resolveDeepDetails(ctx, client, targetURL, baseURL, &item)
		results = []SearchResult{item}
	} else {
		results, err = searchHDMovie20Parallel(ctx, client, baseURL, query, *limitFlag, deep)
		if err != nil {
			log.Fatalf("Search failed: %v", err)
		}
	}

	resp := SearchResponse{
		Query:        query,
		BaseURL:      baseURL,
		TotalResults: len(results),
		FetchedAt:    time.Now().Format(time.RFC3339),
		Results:      results,
	}

	if *jsonFlag {
		outBytes, _ := json.MarshalIndent(resp, "", "  ")
		fmt.Println(string(outBytes))
		return
	}

	renderSearchResultsList(resp)
}
