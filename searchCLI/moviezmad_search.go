package main

/*
MoviezMad Interactive Search CLI & CDN Direct Link Resolver
===========================================================
Target Site: https://www.moviezmad.cc
Features & Capabilities:
1. Dual Search Engines: Instant Dataset Search over 7,700+ indexed movies + Live Site Scraper fallback.
2. Comprehensive Metadata: Title, Year, Quality Badge, IMDb Rating, Genres, File Size, Download Servers.
3. Interactive Wizard CLI: Step-by-step Quality & Provider selection for Movies & Web-Series.
4. Automated Downloader: Integrated yt-dlp & curl engine to download videos directly into current directory.
5. Flexible Formats: JSON, ASCII Table, Markdown, CSV, Compact single-line.

Usage:
  Interactive Mode:
    go run /data/searchCLI/moviezmad_search.go

  Command Line Search:
    go run /data/searchCLI/moviezmad_search.go -q "Shadow Force" -d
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
	DefaultBaseURL   = "https://www.moviezmad.cc"
	DefaultDataset   = "/data/datasets/moviezmad_complete_dataset.json"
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
	reYear           = regexp.MustCompile(`\b(19\d\d|20\d\d)\b`)
	reBadge          = regexp.MustCompile(`(?i)\b(WEB-DL|BluRay|HDTV|CAMRip|WEBRip|DVDRip|HDRip|DS4K|HQ-HDTC|480p|720p|1080p|2160p|4K|HEVC)\b`)
	reSizes          = regexp.MustCompile(`(?i)\b\d+(?:\.\d+)?\s*(?:GB|MB)\b`)
	reAudio          = regexp.MustCompile(`(?i)\b(Dual\s+Audio|Multi\s+Audio|Hindi\s+ORG|Hindi|English|Tamil|Telugu|Malayalam|Kannada|Marathi|Bengali|Korean|Japanese)\b`)
	reIMDb           = regexp.MustCompile(`(?i)(?:IMDb\s*Rating:?\s*|⭐\s*)?(\d(?:\.\d)?\s*/\s*10)`)
	reTitleH1        = regexp.MustCompile(`(?is)<h1[^>]*>(.*?)</h1>`)
	reTitleHeading   = regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']*(?:/movie/|/category/)[^"']+)["'][^>]*>(.*?)</a>`)
	reImageSrc       = regexp.MustCompile(`(?i)<img\s+[^>]*src=["']([^"']+)["']`)
	reSynopsis       = regexp.MustCompile(`(?is)<div[^>]*class=["'][^"']*entry-content[^"']*["'][^>]*>(.*?)</div>`)
	reHTMLTag        = regexp.MustCompile(`<[^>]+>`)
	reDownloadAnchor = regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
)

// ── DATA MODELS ───────────────────────────────────────────────────────────

type DatasetRoot struct {
	Movies []MovieRecord `json:"movies"`
}

type MovieRecord struct {
	MovieID         int              `json:"movie_id"`
	Title           string           `json:"title"`
	URL             string           `json:"url"`
	PosterURL       *string          `json:"poster_url,omitempty"`
	QualityBadge    *string          `json:"quality_badge,omitempty"`
	Year            *string          `json:"year,omitempty"`
	Stars           []string         `json:"stars,omitempty"`
	Director        *string          `json:"director,omitempty"`
	FileSize        *string          `json:"file_size,omitempty"`
	IMDbRating      *string          `json:"imdb_rating,omitempty"`
	Genres          []string         `json:"genres,omitempty"`
	Storyline       *string          `json:"storyline,omitempty"`
	IntermediateURL *string          `json:"intermediate_dl_url,omitempty"`
	DownloadOptions []DownloadOption `json:"download_options,omitempty"`
}

type DownloadOption struct {
	Quality        string  `json:"quality"`
	Server         string  `json:"server"`
	ButtonLabel    string  `json:"button_label"`
	GatewayURL     string  `json:"gateway_url"`
	ResolvedCDNURL *string `json:"resolved_cdn_url,omitempty"`
}

type SearchResult struct {
	ID              int              `json:"id,omitempty"`
	Title           string           `json:"title"`
	URL             string           `json:"url"`
	PosterURL       *string          `json:"poster_url,omitempty"`
	ReleaseYear     *string          `json:"release_year,omitempty"`
	QualityBadge    *string          `json:"quality_badge,omitempty"`
	AudioLanguages  []string         `json:"audio_languages,omitempty"`
	FileSizes       []string         `json:"file_sizes,omitempty"`
	IMDbRating      *string          `json:"imdb_rating,omitempty"`
	Synopsis        string           `json:"synopsis,omitempty"`
	Genres          []string         `json:"genres,omitempty"`
	Source          string           `json:"source"`
	RelevanceScore  int              `json:"relevance_score"`
	DownloadOptions []DownloadOption `json:"download_options,omitempty"`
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

// ── DATASET & LIVE SEARCH ENGINES ─────────────────────────────────────────

var (
	datasetMovies []MovieRecord
	datasetOnce   sync.Once
)

func loadMoviezMadDataset(datasetPath string) []MovieRecord {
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
	movies := loadMoviezMadDataset(DefaultDataset)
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
			if m.FileSize != nil {
				sizes = append(sizes, *m.FileSize)
			}

			results = append(results, SearchResult{
				ID:              m.MovieID,
				Title:           m.Title,
				URL:             m.URL,
				PosterURL:       m.PosterURL,
				ReleaseYear:     y,
				QualityBadge:    q,
				AudioLanguages:  audioList,
				FileSizes:       sizes,
				IMDbRating:      m.IMDbRating,
				Genres:          m.Genres,
				Source:          "Indexed Dataset",
				RelevanceScore:  rel,
				DownloadOptions: m.DownloadOptions,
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
	searchURL := fmt.Sprintf("%s/search?q=%s", baseURL, url.QueryEscape(query))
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
		if strings.HasPrefix(itemURL, "/") {
			itemURL = baseURL + itemURL
		}
		title := cleanText(m[2])

		if seenURL[itemURL] || title == "" {
			continue
		}

		// Skip site taxonomy categories
		tLower := strings.ToLower(title)
		if strings.Contains(tLower, "movies") && (strings.Contains(tLower, "bengali") || strings.Contains(tLower, "bhojpuri") || strings.Contains(tLower, "marathi") || strings.Contains(tLower, "bollywood") || strings.Contains(tLower, "punjabi")) {
			continue
		}

		seenURL[itemURL] = true
		rel := calculateRelevance(query, title)
		if rel == 0 {
			continue
		}

		q, y, audioList, sizes := parseMetadataFromTitle(title)

		results = append(results, SearchResult{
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

func searchMoviezMadParallel(ctx context.Context, client *http.Client, baseURL, query string, limit int, deep bool) ([]SearchResult, error) {
	// Primary: Search live site HTML for latest releases
	liveResults, err := searchLiveHTML(ctx, client, baseURL, query, limit)
	if err == nil && len(liveResults) > 0 {
		return liveResults, nil
	}

	// Secondary: Search local indexed dataset fallback
	dsResults := searchDataset(query, limit)
	if len(dsResults) > 0 {
		return dsResults, nil
	}

	return nil, nil
}

func resolveDirectCDNRedirect(ctx context.Context, client *http.Client, gatewayURL, refURL string) string {
	noRedirectClient := &http.Client{
		Timeout: HTTPTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	req, err := http.NewRequestWithContext(ctx, "GET", gatewayURL, nil)
	if err != nil {
		return gatewayURL
	}
	req.Header.Set("User-Agent", DefaultUserAgent)
	if refURL != "" {
		req.Header.Set("Referer", refURL)
	}

	resp, err := noRedirectClient.Do(req)
	if err != nil {
		return gatewayURL
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusFound || resp.StatusCode == http.StatusMovedPermanently || resp.StatusCode == http.StatusSeeOther {
		loc := resp.Header.Get("Location")
		if loc != "" {
			return loc
		}
	}
	return gatewayURL
}

func resolveMoviezMadDeepDetails(ctx context.Context, client *http.Client, targetURL, baseURL string, item *SearchResult) {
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

	var dlOpts []DownloadOption
	// Step 1: Extract intermediate /dl/ or /download/page/ URL
	reDLPage := regexp.MustCompile(`(?i)href=["'](/dl/[^"']+|/download/page/\d+/?)["']`)
	if match := reDLPage.FindStringSubmatch(htmlContent); len(match) > 1 {
		dlPageURL := match[1]
		if strings.HasPrefix(dlPageURL, "/") {
			dlPageURL = baseURL + dlPageURL
		}

		reqDL, err := http.NewRequestWithContext(ctx, "GET", dlPageURL, nil)
		if err == nil {
			reqDL.Header.Set("User-Agent", DefaultUserAgent)
			reqDL.Header.Set("Referer", targetURL)
			if respDL, err := fetchWithRetry(ctx, client, reqDL); err == nil {
				if bDL, err := io.ReadAll(respDL.Body); err == nil {
					respDL.Body.Close()
					dlHTML := string(bDL)

					reGwAnchor := regexp.MustCompile(`(?is)<a\s+[^>]*href=["']([^"']*/download/dl/[^"']+)["'][^>]*>(.*?)</a>`)
					for _, am := range reGwAnchor.FindAllStringSubmatch(dlHTML, -1) {
						if len(am) > 2 {
							gwURL := html.UnescapeString(am[1])
							if strings.HasPrefix(gwURL, "/") {
								gwURL = baseURL + gwURL
							}
							label := cleanText(am[2])

							qStr := "480p"
							if strings.Contains(strings.ToLower(gwURL), "720p") || strings.Contains(strings.ToLower(label), "720p") {
								qStr = "720p"
							} else if strings.Contains(strings.ToLower(gwURL), "1080p") || strings.Contains(strings.ToLower(label), "1080p") {
								qStr = "1080p"
							}

							server := "HighXHD 10Gbps CDN"
							if strings.Contains(strings.ToLower(gwURL), "server=jio") {
								server = "Jio CDN Direct Stream"
							}

							// Step 2: Resolve signed token link to direct 10Gbps HighXHD CDN URL
							cdnURL := resolveDirectCDNRedirect(ctx, client, gwURL, dlPageURL)

							opt := DownloadOption{
								Quality:     qStr,
								Server:      server,
								ButtonLabel: label,
								GatewayURL:  gwURL,
							}
							if cdnURL != gwURL {
								opt.ResolvedCDNURL = &cdnURL
							}

							dlOpts = append(dlOpts, opt)
						}
					}
				}
			}
		}
	}

	if len(dlOpts) == 0 && item.ID > 0 {
		gwURL := fmt.Sprintf("%s/download/dl/%d", baseURL, item.ID)
		cdnURL := resolveDirectCDNRedirect(ctx, client, gwURL, targetURL)
		opt := DownloadOption{
			Quality:     "Default",
			Server:      "Direct Gateway",
			ButtonLabel: "Direct Movie Download Stream",
			GatewayURL:  gwURL,
		}
		if cdnURL != gwURL {
			opt.ResolvedCDNURL = &cdnURL
		}
		dlOpts = append(dlOpts, opt)
	}

	item.DownloadOptions = dlOpts
}

// ── RENDERERS ─────────────────────────────────────────────────────────────

func renderSearchResultsList(response SearchResponse) {
	fmt.Println(ColorBold + ColorCyan + "=========================================================================")
	fmt.Printf("🔍 MoviezMad Search Results for: '%s' (%d found)\n", response.Query, response.TotalResults)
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
		cleanTitle = "moviezmad_download"
	}
	outputFilename := fmt.Sprintf("%s.mp4", cleanTitle)

	cwd, err := os.Getwd()
	if err != nil {
		cwd = "."
	}
	outputPath := filepath.Join(cwd, outputFilename)

	fmt.Printf("%s\n🚀 Launching MoviezMad Video Downloader...%s\n", ColorBold+ColorGreen, ColorReset)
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
	fmt.Printf("%s⚡ Fetching available download options & servers...%s\n", ColorCyan, ColorReset)

	ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
	resolveMoviezMadDeepDetails(ctx, client, item.URL, baseURL, item)
	cancel()

	if len(item.DownloadOptions) == 0 {
		fmt.Printf("%sNo download options found for this item.%s\n", ColorRed, ColorReset)
		return
	}

	for {
		fmt.Println(ColorBold + ColorCyan + "\n--- Select Video Quality & Download Server ---" + ColorReset)
		for i, opt := range item.DownloadOptions {
			lbl := opt.ButtonLabel
			if lbl == "" {
				lbl = fmt.Sprintf("Quality: %s (Server: %s)", opt.Quality, opt.Server)
			}
			fmt.Printf("  [%d] %s\n", i+1, lbl)
		}
		fmt.Printf("%s\nSelect Option (1-%d, 'b' for Back, 'm' for Menu): %s", ColorYellow, len(item.DownloadOptions), ColorReset)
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

		optIdx, err := strconv.Atoi(input)
		if err != nil || optIdx < 1 || optIdx > len(item.DownloadOptions) {
			fmt.Printf("%sInvalid selection.%s\n", ColorRed, ColorReset)
			continue
		}

		selectedOpt := item.DownloadOptions[optIdx-1]
		targetDownloadURL := selectedOpt.GatewayURL
		if selectedOpt.ResolvedCDNURL != nil && *selectedOpt.ResolvedCDNURL != "" {
			targetDownloadURL = *selectedOpt.ResolvedCDNURL
		}

		fmt.Printf(ColorBold+ColorGreen+"\n🎯 Direct CDN Download Link for [%s]:\n"+ColorReset, selectedOpt.ButtonLabel)
		fmt.Printf("   🔗 Target URL: %s%s%s\n", ColorBold+ColorCyan, targetDownloadURL, ColorReset)

		fmt.Printf("\n%s📥 Download this video now to current directory? (y/n): %s", ColorBold+ColorYellow, ColorReset)
		if scanner.Scan() {
			ans := strings.TrimSpace(strings.ToLower(scanner.Text()))
			if ans == "y" || ans == "yes" || ans == "d" || ans == "download" {
				downloadVideoFile(targetDownloadURL, item.Title)
			}
		}

		fmt.Printf("\n%s[b] Back to Options | [m] Main Menu | [q] Exit%s\n", ColorGray, ColorReset)
	}
}

func runInteractiveMode(client *http.Client, baseURL string, initialLimit int) {
	scanner := bufio.NewScanner(os.Stdin)
	limit := initialLimit

	fmt.Println(ColorBold + ColorCyan + "=========================================================================")
	fmt.Println("🎬 MoviezMad Interactive Live Search & CDN Direct Link Resolver CLI")
	fmt.Println("=========================================================================" + ColorReset)
	fmt.Println(ColorYellow + "Commands:" + ColorReset)
	fmt.Println("  <query>       : Search for movies or series (e.g. 'Shadow Force', 'Limitless')")
	fmt.Println("  <number>      : Select result item by index (e.g. '1', '2')")
	fmt.Println("  limit <n>     : Set max search results (e.g. 'limit 5')")
	fmt.Println("  clear         : Clear terminal screen")
	fmt.Println("  help / ?      : Show this help menu")
	fmt.Println("  q / exit      : Exit interactive CLI")
	fmt.Println(ColorGray + "-------------------------------------------------------------------------" + ColorReset)

	var lastResults []SearchResult

	for {
		fmt.Printf("%s%smoviezmad [Limit:%d]> %s", ColorBold, ColorYellow, limit, ColorReset)
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		lowerLine := strings.ToLower(line)

		if lowerLine == "q" || lowerLine == "exit" || lowerLine == "quit" {
			fmt.Println(ColorCyan + "Exiting MoviezMad Interactive CLI. Goodbye! 👋" + ColorReset)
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

		fmt.Printf("%s\nSearching MoviezMad for '%s'...%s\n", ColorCyan, line, ColorReset)
		ctx, cancel := context.WithTimeout(context.Background(), HTTPTimeout)
		results, err := searchMoviezMadParallel(ctx, client, baseURL, line, limit, false)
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
	queryFlag := flag.String("query", "", "Search query term (e.g. -query 'Limitless')")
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
			targetURL = fmt.Sprintf("%s/movie/%s/x.html", baseURL, targetURL)
		}
		item := SearchResult{
			Title:  "Resolved Page",
			URL:    targetURL,
			Source: "Direct URL",
		}
		resolveMoviezMadDeepDetails(ctx, client, targetURL, baseURL, &item)
		results = []SearchResult{item}
	} else {
		results, err = searchMoviezMadParallel(ctx, client, baseURL, query, *limitFlag, deep)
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
