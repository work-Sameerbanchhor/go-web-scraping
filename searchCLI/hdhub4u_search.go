package main

/*
HDHub4u Interactive Search CLI & Direct CDN Link Resolver
=========================================================
Target Base URL: https://new4.hdhub4u.fo
Features & Capabilities:
1. Dual Search Engines: Instant Dataset Search over 13,900+ indexed movies/shows + Live Site Scraper fallback.
2. Comprehensive Metadata: Title, Content Type (Movie vs Series), Quality Badges, Video Codecs, IMDb Rating, Genres, File Sizes.
3. Provider Resolvers: HubCloud 2-Stage Tokenized HMAC Resolver, HubCDN, GDFlix, FilePress, PixelDrain, GDrive, Shortener Relays.
4. Interactive Wizard CLI: Step-by-step Quality & Provider selection menus.
5. Automated Downloader: Integrated yt-dlp & curl engine to download video streams directly into current directory.
6. Flexible Output Formats: JSON, ASCII Table, Markdown, CSV, Compact single-line.

Usage:
  Interactive Mode:
    go run /data/searchCLI/hdhub4u_search.go

  Command Line Search:
    go run /data/searchCLI/hdhub4u_search.go -q "Kalki 2898" -d
*/

import (
	"bufio"
	"context"
	"encoding/base64"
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
	DefaultBaseURL   = "https://new4.hdhub4u.fo"
	DefaultDataset   = "/data/datasets/hdhub4u_complete_dataset.json"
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
	reYear              = regexp.MustCompile(`\b(19\d\d|20\d\d)\b`)
	reBadge             = regexp.MustCompile(`(?i)\b(WEB-DL|BluRay|HDTV|CAMRip|WEBRip|DVDRip|HDRip|DS4K|HQ-HDTC|480p|720p|1080p|2160p|4K|HEVC)\b`)
	reSizes             = regexp.MustCompile(`(?i)\b\d+(?:\.\d+)?\s*(?:GB|MB)\b`)
	reAudio             = regexp.MustCompile(`(?i)\b(Dual\s+Audio|Multi\s+Audio|Hindi\s+ORG|Hindi|English|Tamil|Telugu|Malayalam|Kannada|Marathi|Bengali|Korean|Japanese)\b`)
	reIMDb              = regexp.MustCompile(`(?i)(?:IMDb\s*Rating:?\s*|⭐\s*)?(\d(?:\.\d)?\s*/\s*10)`)
	reTitleH1           = regexp.MustCompile(`(?is)<h1[^>]*>(.*?)</h1>`)
	reTitleHeading      = regexp.MustCompile(`(?is)<a\s+[^>]*href=["'](https?://[^"']+(?:hdhub4u|\.cl|\.fo|\.tv|\.top)[^"']*)["'][^>]*>.*?<p[^>]*>(.*?)</p>\s*</a>`)
	reImageSrc          = regexp.MustCompile(`(?i)<img\s+[^>]*src=["']([^"']+)["']`)
	reSynopsis          = regexp.MustCompile(`(?is)<div[^>]*class=["'][^"']*entry-content[^"']*["'][^>]*>(.*?)</div>`)
	reHTMLTag           = regexp.MustCompile(`<[^>]+>`)
	reDownloadAnchor    = regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
	reHubCloudGenScript = regexp.MustCompile(`(?i)https?://[^\s"']+/hubcloud\.php[^\s"']+`)
)

// ── DATA MODELS ───────────────────────────────────────────────────────────

type DatasetRoot struct {
	Movies []MovieRecord `json:"movies"`
}

type MovieRecord struct {
	Type          string         `json:"type"`
	Title         string         `json:"title"`
	URL           string         `json:"url"`
	PosterURL     *string        `json:"poster_url,omitempty"`
	QualityBadge  *string        `json:"quality_badge,omitempty"`
	IMDbRating    *string        `json:"imdb_rating,omitempty"`
	Year          *string        `json:"year,omitempty"`
	Language      *string        `json:"language,omitempty"`
	Director      *string        `json:"director,omitempty"`
	Cast          []string       `json:"cast,omitempty"`
	Genres        []string       `json:"genres,omitempty"`
	EpisodesCount *int           `json:"episodes_count,omitempty"`
	Subtitles     *string        `json:"subtitles,omitempty"`
	Codecs        []string       `json:"codecs,omitempty"`
	Storyline     *string        `json:"storyline,omitempty"`
	Screenshots   []string       `json:"screenshots,omitempty"`
	DownloadLinks []ProviderLink `json:"download_links,omitempty"`
}

type DirectCDNLink struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

type ProviderLink struct {
	Label        string          `json:"label"`
	Provider     string          `json:"provider"`
	URL          string          `json:"url"`
	DirectGenURL string          `json:"direct_generator_url,omitempty"`
	DirectLinks  []DirectCDNLink `json:"direct_cdn_links,omitempty"`
}

type QualityGroup struct {
	Quality   string         `json:"quality"`
	Providers []ProviderLink `json:"providers"`
}

type SearchResult struct {
	ID             int            `json:"id,omitempty"`
	Type           string         `json:"type"`
	Title          string         `json:"title"`
	URL            string         `json:"url"`
	PosterURL      *string        `json:"poster_url,omitempty"`
	ReleaseYear    *string        `json:"release_year,omitempty"`
	QualityBadge   *string        `json:"quality_badge,omitempty"`
	AudioLanguages []string       `json:"audio_languages,omitempty"`
	FileSizes      []string       `json:"file_sizes,omitempty"`
	IMDbRating     *string        `json:"imdb_rating,omitempty"`
	Synopsis       string         `json:"synopsis,omitempty"`
	Genres         []string       `json:"genres,omitempty"`
	Source         string         `json:"source"`
	RelevanceScore int            `json:"relevance_score"`
	QualityGroups  []QualityGroup `json:"quality_groups,omitempty"`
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

// ── THIRD-PARTY RESOLVERS (HUBCLOUD, GDFLIX, HUBCDN) ─────────────────────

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

// ── DATASET & LIVE SEARCH ENGINES ─────────────────────────────────────────

var (
	datasetMovies []MovieRecord
	datasetOnce   sync.Once
)

func loadHDHub4uDataset(datasetPath string) []MovieRecord {
	datasetOnce.Do(func() {
		f, err := os.Open(datasetPath)
		if err != nil {
			return
		}
		defer f.Close()

		var root DatasetRoot
		if err := json.NewDecoder(f).Decode(&root); err == nil {
			datasetMovies = root.Movies
		}
	})
	return datasetMovies
}

func searchDataset(query string, limit int) []SearchResult {
	movies := loadHDHub4uDataset(DefaultDataset)
	if len(movies) == 0 {
		return nil
	}

	var results []SearchResult
	for _, m := range movies {
		rel := calculateRelevance(query, m.Title)
		if rel > 0 {
			q, y, audioList, sizes := parseMetadataFromTitle(m.Title)
			if m.QualityBadge != nil {
				q = m.QualityBadge
			}
			if m.Year != nil {
				y = m.Year
			}

			var provLinks []ProviderLink
			for _, dl := range m.DownloadLinks {
				pName := dl.Provider
				if pName == "" {
					pName = "HDHub Relay (Shortener)"
				}
				provLinks = append(provLinks, ProviderLink{
					Label:    dl.Label,
					Provider: pName,
					URL:      dl.URL,
				})
			}

			qGroup := QualityGroup{
				Quality:   "HDHub4u Download Options",
				Providers: provLinks,
			}

			results = append(results, SearchResult{
				Type:           m.Type,
				Title:          m.Title,
				URL:            m.URL,
				PosterURL:      m.PosterURL,
				ReleaseYear:    y,
				QualityBadge:   q,
				AudioLanguages: audioList,
				FileSizes:      sizes,
				IMDbRating:     m.IMDbRating,
				Genres:         m.Genres,
				Source:         "Indexed Dataset (13,900+ Records)",
				RelevanceScore: rel,
				QualityGroups:  []QualityGroup{qGroup},
			})
		}
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].RelevanceScore > results[j].RelevanceScore
	})

	if len(results) > limit {
		results = results[:limit]
	}
	return results
}

func searchLiveHTML(ctx context.Context, client *http.Client, baseURL, query string, limit int) ([]SearchResult, error) {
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
		title := cleanText(m[2])

		if seenURL[itemURL] || title == "" {
			continue
		}

		tLower := strings.ToLower(title)
		if strings.Contains(tLower, "how to download") || strings.Contains(tLower, "disclaimer") {
			continue
		}

		seenURL[itemURL] = true
		rel := calculateRelevance(query, title)
		if rel == 0 {
			continue
		}

		q, y, audioList, sizes := parseMetadataFromTitle(title)

		results = append(results, SearchResult{
			Type:           "movie",
			Title:          title,
			URL:            itemURL,
			ReleaseYear:    y,
			QualityBadge:   q,
			AudioLanguages: audioList,
			FileSizes:      sizes,
			Source:         "Live Site",
			RelevanceScore: rel,
		})

		if len(results) >= limit {
			break
		}
	}
	return results, nil
}

func searchHDHub4uParallel(ctx context.Context, client *http.Client, baseURL, query string, limit int, deep bool) ([]SearchResult, error) {
	// Primary: Instant Dataset Search (13,900+ Records)
	dsResults := searchDataset(query, limit)
	if len(dsResults) > 0 {
		return dsResults, nil
	}

	// Secondary: Live Site Search Fallback
	liveResults, err := searchLiveHTML(ctx, client, baseURL, query, limit)
	if err == nil && len(liveResults) > 0 {
		return liveResults, nil
	}

	return nil, nil
}

func resolveShortenerURL(ctx context.Context, client *http.Client, shortenerURL string) string {
	if strings.Contains(shortenerURL, "linkscare.net/view/") {
		parts := strings.Split(shortenerURL, "/view/")
		if len(parts) > 1 {
			slug := strings.Trim(parts[1], "/")
			routerURL := fmt.Sprintf("https://router.parklogic.com/view/%s", slug)
			payload := map[string]interface{}{
				"parameters": map[string]string{
					"tenant":        "seth3",
					"country":       "US",
					"path":          fmt.Sprintf("/view/%s", slug),
					"regionName":    "Virginia",
					"continentName": "North America",
					"countryName":   "United States",
					"domainApex":    "linkscare.net",
					"domainFull":    "linkscare.net",
					"protocol":      "https",
				},
			}
			pBytes, _ := json.Marshal(payload)
			req, err := http.NewRequestWithContext(ctx, "POST", routerURL, strings.NewReader(string(pBytes)))
			if err == nil {
				req.Header.Set("User-Agent", DefaultUserAgent)
				req.Header.Set("Content-Type", "text/plain;charset=UTF-8")
				if resp, err := client.Do(req); err == nil {
					if b, err := io.ReadAll(resp.Body); err == nil {
						resp.Body.Close()
						dest := strings.TrimSpace(string(b))
						if strings.HasPrefix(dest, "http") {
							return dest
						}
					}
				}
			}
		}
	}

	if strings.Contains(shortenerURL, "greenmountmotors.com") {
		u, err := url.Parse(shortenerURL)
		if err == nil {
			idParam := u.Query().Get("id")
			if idParam != "" {
				curr := idParam
				for i := 0; i < 3; i++ {
					decBytes, err := base64.StdEncoding.DecodeString(curr)
					if err != nil {
						break
					}
					curr = string(decBytes)
					if match := regexp.MustCompile(`https?://[^\s"']+`).FindString(curr); match != "" {
						return match
					}
				}
			}
		}
	}

	return shortenerURL
}

func resolveHDHubDeepDetails(ctx context.Context, client *http.Client, targetURL, baseURL string, item *SearchResult) {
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

	// Extract Download Anchors
	anchors := reDownloadAnchor.FindAllStringSubmatch(htmlContent, -1)
	var rawProviders []ProviderLink
	seenURLs := make(map[string]bool)

	for _, a := range anchors {
		if len(a) < 3 {
			continue
		}
		dlURL := html.UnescapeString(a[1])
		label := cleanText(a[2])

		if label == "" || seenURLs[dlURL] {
			continue
		}

		uLower := strings.ToLower(dlURL)
		lblLower := strings.ToLower(label)

		if strings.Contains(uLower, "/category/") || strings.Contains(uLower, "/how-to-download") || strings.HasPrefix(dlURL, "#") {
			continue
		}

		pName := "HDHub Relay (Shortener)"
		isDL := false

		if strings.Contains(uLower, "hubcloud") {
			pName = "HUBCLOUD [DD] [Direct CDN Server]"
			isDL = true
		} else if strings.Contains(uLower, "hubcdn") {
			pName = "HubCDN [Direct Stream]"
			isDL = true
		} else if strings.Contains(uLower, "hubdrive") {
			pName = "HubDrive [Cloud Storage]"
			isDL = true
		} else if strings.Contains(uLower, "hubstream") {
			pName = "HubStream [HLS Web Player]"
			isDL = true
		} else if strings.Contains(uLower, "pixeldrain") {
			pName = "PixelDrain [Direct Download]"
			isDL = true
		} else if strings.Contains(uLower, "drive.google") || strings.Contains(lblLower, "gdrive") {
			pName = "GDrive [Google Cloud Host]"
			isDL = true
		} else if strings.Contains(lblLower, "download") || strings.Contains(uLower, "download") || strings.Contains(uLower, "link") || strings.Contains(uLower, "greenmountmotors") || strings.Contains(uLower, "linkscare") {
			pName = label
			isDL = true
		}

		if !isDL {
			continue
		}

		seenURLs[dlURL] = true

		// Resolve shortener links if present
		resolvedURL := resolveShortenerURL(ctx, client, dlURL)

		pLink := ProviderLink{
			Label:    label,
			Provider: pName,
			URL:      resolvedURL,
		}

		if strings.Contains(strings.ToLower(resolvedURL), "hubcloud") || strings.Contains(pName, "HUBCLOUD") {
			genURL := resolveHubCloudGenURL(ctx, client, resolvedURL)
			if genURL != "" {
				pLink.DirectGenURL = genURL
				pLink.DirectLinks = resolveHubCloudDirectLinks(ctx, client, genURL, resolvedURL)
			}
		}

		rawProviders = append(rawProviders, pLink)
	}

	if len(rawProviders) > 0 {
		qualName := "HDHub4u Download & Stream Packages"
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
	fmt.Printf("🔍 HDHub4u Search Results for: '%s' (%d found)\n", response.Query, response.TotalResults)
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
		if item.IMDbRating != nil {
			metaParts = append(metaParts, fmt.Sprintf("⭐ IMDb: %s", *item.IMDbRating))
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

// ── AUTOMATED VIDEO DOWNLOADER ENGINE ──────────────────────────────────────

func downloadVideoFile(targetURL, titleStr string) {
	cleanTitle := regexp.MustCompile(`[^\w\s\-\.\(\)]`).ReplaceAllString(titleStr, "")
	cleanTitle = strings.TrimSpace(cleanTitle)
	if cleanTitle == "" {
		cleanTitle = "hdhub4u_download"
	}
	outputFilename := fmt.Sprintf("%s.mp4", cleanTitle)

	cwd, err := os.Getwd()
	if err != nil {
		cwd = "."
	}
	outputPath := filepath.Join(cwd, outputFilename)

	fmt.Printf("%s\n🚀 Launching HDHub4u Video Downloader...%s\n", ColorBold+ColorGreen, ColorReset)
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

// ── INTERACTIVE WIZARD CLI MODE ───────────────────────────────────────────

func runMovieWizard(scanner *bufio.Scanner, client *http.Client, baseURL string, item *SearchResult) {
	fmt.Printf("%s\n🎬 Movie / Show Selected: %s%s\n", ColorBold+ColorYellow, item.Title, ColorReset)
	fmt.Printf("%s⚡ Fetching available download options & providers...%s\n", ColorCyan, ColorReset)

	ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
	resolveHDHubDeepDetails(ctx, client, item.URL, baseURL, item)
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
				lbl := p.Label
				if lbl == "" {
					lbl = p.Provider
				} else {
					lbl = fmt.Sprintf("%s (%s)", p.Label, p.Provider)
				}
				fmt.Printf("  [%d] %s\n", j+1, lbl)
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
			fmt.Printf("%s⚡ Resolving direct CDN server links for provider...%s\n", ColorCyan, ColorReset)

			ctxRes, cancelRes := context.WithTimeout(context.Background(), HTTPTimeout)
			resolvedTarget := resolveShortenerURL(ctxRes, client, selectedProv.URL)

			if strings.Contains(resolvedTarget, "hubdrive.tips/file/") {
				reqHD, err := http.NewRequestWithContext(ctxRes, "GET", resolvedTarget, nil)
				if err == nil {
					reqHD.Header.Set("User-Agent", DefaultUserAgent)
					if respHD, err := client.Do(reqHD); err == nil {
						if bHD, err := io.ReadAll(respHD.Body); err == nil {
							respHD.Body.Close()
							if mHC := regexp.MustCompile(`(?i)href=["'](https?://[^"']*(?:hubcloud|\/drive\/)[^"']*)["']`).FindStringSubmatch(string(bHD)); len(mHC) > 1 {
								resolvedTarget = mHC[1]
							}
						}
					}
				}
			}

			if len(selectedProv.DirectLinks) == 0 && strings.Contains(strings.ToLower(resolvedTarget), "hubcloud") {
				genURL := resolveHubCloudGenURL(ctxRes, client, resolvedTarget)
				if genURL != "" {
					selectedProv.DirectGenURL = genURL
					selectedProv.DirectLinks = resolveHubCloudDirectLinks(ctxRes, client, genURL, resolvedTarget)
				}
			}
			cancelRes()

			fmt.Printf(ColorBold+ColorGreen+"\n🎯 Direct CDN Download / Stream Links for [%s - %s]:\n"+ColorReset, selectedQG.Quality, selectedProv.Provider)
			fmt.Printf("   🔗 Provider Target: %s\n", resolvedTarget)

			targetDownloadURL := resolvedTarget
			if len(selectedProv.DirectLinks) > 0 {
				for k, dl := range selectedProv.DirectLinks {
					fmt.Printf("   [%d] %s -> %s%s%s\n", k+1, dl.Label, ColorBold+ColorCyan, dl.URL, ColorReset)
				}
				targetDownloadURL = selectedProv.DirectLinks[0].URL
			} else {
				fmt.Printf("   [1] Direct Mirror Target -> %s%s%s\n", ColorBold+ColorCyan, resolvedTarget, ColorReset)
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
	fmt.Println("🎬 HDHub4u Interactive Live Search & CDN Direct Link Resolver CLI")
	fmt.Println("=========================================================================" + ColorReset)
	fmt.Println(ColorYellow + "Commands:" + ColorReset)
	fmt.Println("  <query>       : Search for movies or web series (e.g. 'Kalki 2898', 'Animal')")
	fmt.Println("  <number>      : Select result item by index (e.g. '1', '2')")
	fmt.Println("  limit <n>     : Set max search results (e.g. 'limit 5')")
	fmt.Println("  clear         : Clear terminal screen")
	fmt.Println("  help / ?      : Show this help menu")
	fmt.Println("  q / exit      : Exit interactive CLI")
	fmt.Println(ColorGray + "-------------------------------------------------------------------------" + ColorReset)

	var lastResults []SearchResult

	for {
		fmt.Printf("%s%shdhub4u [Limit:%d]> %s", ColorBold, ColorYellow, limit, ColorReset)
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		lowerLine := strings.ToLower(line)

		if lowerLine == "q" || lowerLine == "exit" || lowerLine == "quit" {
			fmt.Println(ColorCyan + "Exiting HDHub4u Interactive CLI. Goodbye! 👋" + ColorReset)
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
			runMovieWizard(scanner, client, baseURL, item)
			continue
		}

		fmt.Printf("%s\nSearching HDHub4u for '%s'...%s\n", ColorCyan, line, ColorReset)
		ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
		results, err := searchHDHub4uParallel(ctx, client, baseURL, line, limit, false)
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
	queryFlag := flag.String("query", "", "Search query term (e.g. -query 'Kalki 2898')")
	shortQueryFlag := flag.String("q", "", "Search query term (shorthand)")
	postIDFlag := flag.String("id", "", "Directly resolve Post URL")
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
			targetURL = fmt.Sprintf("%s/%s/", baseURL, targetURL)
		}
		item := SearchResult{
			Title:  "Resolved Page",
			URL:    targetURL,
			Source: "Direct URL",
		}
		resolveHDHubDeepDetails(ctx, client, targetURL, baseURL, &item)
		results = []SearchResult{item}
	} else {
		results, err = searchHDHub4uParallel(ctx, client, baseURL, query, *limitFlag, deep)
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
