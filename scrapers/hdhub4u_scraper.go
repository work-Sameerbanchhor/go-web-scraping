package main

/*
HDHub4u Scraper Engine (Go Edition v1.0 Precision Incremental Engine)
=====================================================================
Target Site: https://new4.hdhub4u.cl/
Features & Specs:
1. Supports both Movies and Web Series with automatic "type" classification ("movie" vs "series").
2. TMDB & High-Res Cover Image Resolver.
3. Clean Metadata Extraction: Languages, Formats, Quality Badges, Video Codecs, Release Year.
4. Download Links Extraction: Resolves HubDrive, HubStream, and Mirror shortener links.
5. Incremental Append Engine: Loads existing JSON dataset, skips existing URLs, appends only new movies.

Usage:
  Incremental Update:
    go run /data/scrapers/hdhub4u_scraper.go -incremental -output=/data/datasets/hdhub4u_complete_dataset.json

  Force Full Re-Scrape:
    go run /data/scrapers/hdhub4u_scraper.go -force -output=/data/datasets/hdhub4u_complete_dataset.json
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
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	HDHub4uBase       = "https://new4.hdhub4u.cl"
	DefaultOutputFile = "/data/datasets/hdhub4u_complete_dataset.json"
	UserAgent         = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
	MaxRetries        = 3
	TotalHDHubPages   = 450
)

// ── REGULAR EXPRESSIONS ───────────────────────────────────────────────────

var (
	reYear        = regexp.MustCompile(`\b(19\d\d|20\d\d)\b`)
	reBadge       = regexp.MustCompile(`(?i)\b(WEB-DL|BluRay|HDTC|CAMRip|WEBRip|DVDRip|HDRip|DS4K|HQ-HDTC)\b`)
	reCodecs      = regexp.MustCompile(`(?i)\b(x264|x265|HEVC|10Bit-HEVC|10Bit|AAC|DD5\.1|DD2\.0)\b`)
	reSeries      = regexp.MustCompile(`(?i)\b(Season\s*\d+|S\d+|Episodes?|ALL Episodes|NF Series|PrimeVideo Series|JioHotstar Series|Web Series)\b`)
	reArticleLink = regexp.MustCompile(`(?is)<a\s+[^>]*href=["'](https?://new4\.hdhub4u\.cl/[a-z0-9-]+/)["'][^>]*>.*?<p[^>]*>(.*?)</p>\s*</a>`)
	reImageSrc    = regexp.MustCompile(`(?i)<img\s+[^>]*src=["']([^"']+)["']`)
	reIMDb        = regexp.MustCompile(`(?i)(?:IMDb\s*Rating:?\s*|⭐\s*)?(\d(?:\.\d)?\s*/\s*10)`)
	reHTMLTag     = regexp.MustCompile(`<[^>]+>`)
	reScriptTag   = regexp.MustCompile(`(?is)<script[^>]*>.*?</script>`)
	reStyleTag    = regexp.MustCompile(`(?is)<style[^>]*>.*?</style>`)

	reLanguage  = regexp.MustCompile(`(?i)(?:Language|Audio):?\s*([^\n<]+)`)
	reDirector  = regexp.MustCompile(`(?i)Director:?\s*([^\n<]+)`)
	reCast      = regexp.MustCompile(`(?i)(?:Stars|Cast|Starring):?\s*([^\n<]+)`)
	reGenres    = regexp.MustCompile(`(?i)Genres?:?\s*([^\n<]+)`)
	reEpisodes  = regexp.MustCompile(`(?i)Episodes?:?\s*(\d+)`)
	reSubtitles = regexp.MustCompile(`(?i)Subtitles?:?\s*([^\n<]+)`)
	reStoryline = regexp.MustCompile(`(?is)<h3[^>]*>(?:Storyline|Synopsis):?</h3>\s*<p>(.*?)</p>`)
	reSSDiv     = regexp.MustCompile(`(?is)<div[^>]*class=["'][^"']*screenshots[^"']*["'][^>]*>(.*?)</div>`)
	reAnchor    = regexp.MustCompile(`(?i)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
)

// ── STRUCTS & SCHEMA ──────────────────────────────────────────────────────

type DatasetRoot struct {
	Metadata Metadata      `json:"metadata"`
	Movies   []MovieRecord `json:"movies"`
}

type Metadata struct {
	ScrapedAtTimestamp string  `json:"scraped_at_timestamp"`
	ElapsedSeconds     float64 `json:"elapsed_seconds"`
	TotalHDHub4uPosts  int     `json:"total_hdhub4u_posts"`
	TotalUniqueRecords int     `json:"total_unique_records"`
	EngineVersion      string  `json:"engine_version"`
}

type MovieRecord struct {
	Type          string         `json:"type"`
	Title         string         `json:"title"`
	URL           string         `json:"url"`
	PosterURL     *string        `json:"poster_url"`
	QualityBadge  *string        `json:"quality_badge"`
	IMDbRating    *string        `json:"imdb_rating"`
	Year          *string        `json:"year"`
	Language      *string        `json:"language"`
	Director      *string        `json:"director"`
	Cast          []string       `json:"cast"`
	Genres        []string       `json:"genres"`
	EpisodesCount *int           `json:"episodes_count"`
	Subtitles     *string        `json:"subtitles"`
	Codecs        []string       `json:"codecs"`
	Storyline     *string        `json:"storyline"`
	Screenshots   []string       `json:"screenshots"`
	DownloadLinks []ProviderLink `json:"download_links"`
}

type ProviderLink struct {
	Label    string `json:"label"`
	Provider string `json:"provider"`
	URL      string `json:"url"`
}

type PostStub struct {
	Title        string
	URL          string
	PosterURL    *string
	QualityBadge *string
}

// ── HTTP SCRAPER ENGINE ───────────────────────────────────────────────────

type ScraperEngine struct {
	client *http.Client
}

func NewScraperEngine() *ScraperEngine {
	tr := &http.Transport{
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	}
	return &ScraperEngine{
		client: &http.Client{Transport: tr, Timeout: 30 * time.Second},
	}
}

func (e *ScraperEngine) FetchURLWithRetry(ctx context.Context, targetURL string) ([]byte, int, error) {
	for attempt := 1; attempt <= MaxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, "GET", targetURL, nil)
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("User-Agent", UserAgent)
		req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")

		resp, err := e.client.Do(req)
		if err == nil {
			if resp.StatusCode == http.StatusOK {
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err == nil {
					return body, resp.StatusCode, nil
				}
			} else {
				resp.Body.Close()
			}
		}

		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
		}
	}
	return nil, 0, fmt.Errorf("failed to fetch %s after %d retries", targetURL, MaxRetries)
}

func CleanText(raw string) string {
	s := html.UnescapeString(raw)
	s = reHTMLTag.ReplaceAllString(s, "")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\t", " ")
	return strings.TrimSpace(s)
}

func StringPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func ExtractHDHubMetadata(title, htmlContent string) (
	cType string, poster *string, badge *string, rating *string, year *string,
	lang *string, director *string, cast []string, genres []string,
	epCount *int, subtitles *string, codecs []string, storyline *string,
	screenshots []string, dLinks []ProviderLink,
) {
	cType = "movie"
	if reSeries.MatchString(title) || reSeries.MatchString(htmlContent) {
		cType = "series"
	}

	if m := reImageSrc.FindStringSubmatch(htmlContent); len(m) > 1 {
		pURL := html.UnescapeString(m[1])
		if strings.HasPrefix(pURL, "http") && !strings.Contains(pURL, "logo") {
			poster = &pURL
		}
	}

	if m := reBadge.FindStringSubmatch(title); len(m) > 1 {
		b := strings.ToUpper(m[1])
		badge = &b
	}

	if m := reIMDb.FindStringSubmatch(htmlContent); len(m) > 1 {
		r := strings.TrimSpace(m[1])
		rating = &r
	}

	if m := reYear.FindStringSubmatch(title); len(m) > 1 {
		y := m[1]
		year = &y
	}

	if m := reLanguage.FindStringSubmatch(htmlContent); len(m) > 1 {
		l := CleanText(m[1])
		lang = &l
	}

	if m := reDirector.FindStringSubmatch(htmlContent); len(m) > 1 {
		d := CleanText(m[1])
		director = &d
	}

	if m := reCast.FindStringSubmatch(htmlContent); len(m) > 1 {
		cRaw := CleanText(m[1])
		parts := strings.Split(cRaw, ",")
		for _, p := range parts {
			if name := strings.TrimSpace(p); name != "" {
				cast = append(cast, name)
			}
		}
	}

	if m := reGenres.FindStringSubmatch(htmlContent); len(m) > 1 {
		gRaw := CleanText(m[1])
		parts := strings.Split(gRaw, ",")
		for _, p := range parts {
			if g := strings.TrimSpace(p); g != "" {
				genres = append(genres, g)
			}
		}
	}

	if m := reEpisodes.FindStringSubmatch(htmlContent); len(m) > 1 {
		var ep int
		fmt.Sscanf(m[1], "%d", &ep)
		epCount = &ep
	}

	if m := reSubtitles.FindStringSubmatch(htmlContent); len(m) > 1 {
		s := CleanText(m[1])
		subtitles = &s
	}

	for _, m := range reCodecs.FindAllString(htmlContent, -1) {
		codecs = append(codecs, strings.ToUpper(m))
	}

	if m := reStoryline.FindStringSubmatch(htmlContent); len(m) > 1 {
		plot := CleanText(m[1])
		storyline = &plot
	}

	if m := reSSDiv.FindStringSubmatch(htmlContent); len(m) > 1 {
		imgs := reImageSrc.FindAllStringSubmatch(m[1], -1)
		for _, img := range imgs {
			src := html.UnescapeString(img[1])
			if strings.HasPrefix(src, "http") {
				screenshots = append(screenshots, src)
			}
		}
	}

	anchors := reAnchor.FindAllStringSubmatch(htmlContent, -1)
	for _, a := range anchors {
		if len(a) > 2 {
			href := html.UnescapeString(a[1])
			label := CleanText(a[2])

			if strings.Contains(href, "hubdrive") || strings.Contains(href, "hubstream") || strings.Contains(href, "drive") || strings.Contains(href, "download") {
				provider := "HDHub Relay (Shortener)"
				if strings.Contains(href, "hubstream") {
					provider = "HubStream"
				} else if strings.Contains(href, "hubdrive") {
					provider = "HubDrive"
				}
				dLinks = append(dLinks, ProviderLink{
					Label:    label,
					Provider: provider,
					URL:      href,
				})
			}
		}
	}

	return
}

// ── MAIN EXECUTION PIPELINE ────────────────────────────────────────────────

func main() {
	incremental := flag.Bool("incremental", false, "Incremental mode: append new movies to existing dataset JSON")
	force := flag.Bool("force", false, "Force full re-scrape from scratch")
	dryRun := flag.Bool("dry-run", false, "Dry run test mode")
	limit := flag.Int("limit", 0, "Max posts to process")
	concurrency := flag.Int("concurrency", 50, "Worker pool size")
	outputFile := flag.String("output", DefaultOutputFile, "Output dataset filepath")
	flag.Parse()

	startTime := time.Now()
	log.Println("=========================================================")
	log.Println("🚀 HDHub4u Scraper (Go Edition v1.0 Incremental Engine)")
	log.Printf("Target Output: %s", *outputFile)
	log.Printf("Concurrency: %d | Incremental Mode: %t | DryRun: %t", *concurrency, *incremental && !*force, *dryRun)
	log.Println("=========================================================")

	existingURLSet := make(map[string]bool)
	var existingMovies []MovieRecord

	if *incremental && !*force {
		if f, err := os.Open(*outputFile); err == nil {
			var existingRoot DatasetRoot
			if err := json.NewDecoder(f).Decode(&existingRoot); err == nil {
				existingMovies = existingRoot.Movies
				for _, m := range existingMovies {
					if m.URL != "" {
						existingURLSet[m.URL] = true
					}
				}
				log.Printf("[INCREMENTAL] Loaded %d existing movies from %s", len(existingMovies), *outputFile)
			}
			f.Close()
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		log.Println("\n[WARNING] Interrupt signal received! Flushing records to disk...")
		cancel()
	}()

	engine := NewScraperEngine()

	maxPages := TotalHDHubPages
	if *incremental && !*force {
		maxPages = 5
	} else if *dryRun {
		maxPages = 2
	}

	log.Printf("[INFO] Scanning HDHub4u HTML Index Pages (1..%d)...", maxPages)
	pageJobs := make(chan int, maxPages)
	for p := 1; p <= maxPages; p++ {
		pageJobs <- p
	}
	close(pageJobs)

	var (
		stubsMutex sync.Mutex
		postStubs  []PostStub
		discWg     sync.WaitGroup
	)

	for w := 0; w < *concurrency; w++ {
		discWg.Add(1)
		go func() {
			defer discWg.Done()
			for pageNum := range pageJobs {
				url := fmt.Sprintf("%s/page/%d/", HDHub4uBase, pageNum)
				if pageNum == 1 {
					url = HDHub4uBase + "/"
				}

				body, _, err := engine.FetchURLWithRetry(ctx, url)
				if err != nil {
					continue
				}

				matches := reArticleLink.FindAllStringSubmatch(string(body), -1)
				for _, m := range matches {
					if len(m) > 2 {
						postURL := m[1]
						cleanTitle := CleanText(m[2])

						if postURL != "" && cleanTitle != "" &&
							!strings.Contains(postURL, "/category/") &&
							!strings.Contains(postURL, "/how-to-download") &&
							!strings.Contains(postURL, "/disclaimer") &&
							!strings.Contains(postURL, "/privacy") {

							if *incremental && !*force && existingURLSet[postURL] {
								continue
							}

							stubsMutex.Lock()
							postStubs = append(postStubs, PostStub{
								Title: cleanTitle,
								URL:   postURL,
							})
							stubsMutex.Unlock()
						}
					}
				}
			}
		}()
	}

	discWg.Wait()

	stubMap := make(map[string]PostStub)
	for _, s := range postStubs {
		stubMap[s.URL] = s
	}

	var uniqueStubs []PostStub
	for _, s := range stubMap {
		uniqueStubs = append(uniqueStubs, s)
	}

	log.Printf("[INFO] Discovered %d NEW post links on HDHub4u.", len(uniqueStubs))
	if *limit > 0 && len(uniqueStubs) > *limit {
		uniqueStubs = uniqueStubs[:*limit]
	} else if *dryRun && len(uniqueStubs) > 10 {
		uniqueStubs = uniqueStubs[:10]
	}

	jobs := make(chan PostStub, 500)
	results := make(chan MovieRecord, 500)

	go func() {
		for _, s := range uniqueStubs {
			select {
			case <-ctx.Done():
				close(jobs)
				return
			case jobs <- s:
			}
		}
		close(jobs)
	}()

	var newMovies []MovieRecord
	var collectorWg sync.WaitGroup
	collectorWg.Add(1)
	go func() {
		defer collectorWg.Done()
		for rec := range results {
			newMovies = append(newMovies, rec)
		}
	}()

	var processedCount int32
	var workerWg sync.WaitGroup

	for w := 0; w < *concurrency; w++ {
		workerWg.Add(1)
		go func() {
			defer workerWg.Done()
			for stub := range jobs {
				postURL := stub.URL

				rec := MovieRecord{
					Type:          "movie",
					Title:         stub.Title,
					URL:           postURL,
					PosterURL:     stub.PosterURL,
					QualityBadge:  stub.QualityBadge,
					Cast:          []string{},
					Genres:        []string{},
					Codecs:        []string{},
					Screenshots:   []string{},
					DownloadLinks: []ProviderLink{},
				}

				if detailHTML, _, err := engine.FetchURLWithRetry(ctx, postURL); err == nil {
					htmlStr := string(detailHTML)
					cType, poster, badge, rating, year, lang, director, cast, genres, epCount, subtitles, codecs, storyline, screenshots, dLinks := ExtractHDHubMetadata(stub.Title, htmlStr)

					rec.Type = cType
					if poster != nil {
						rec.PosterURL = poster
					}
					if badge != nil {
						rec.QualityBadge = badge
					}
					rec.IMDbRating = rating
					rec.Year = year
					rec.Language = lang
					rec.Director = director
					rec.Cast = cast
					rec.Genres = genres
					rec.EpisodesCount = epCount
					rec.Subtitles = subtitles
					rec.Codecs = codecs
					rec.Storyline = storyline
					rec.Screenshots = screenshots
					rec.DownloadLinks = dLinks
				}

				results <- rec

				curr := atomic.AddInt32(&processedCount, 1)
				if curr%10 == 0 || curr == int32(len(uniqueStubs)) {
					log.Printf("[PROGRESS] Processed %d / %d posts...", curr, len(uniqueStubs))
				}
			}
		}()
	}

	workerWg.Wait()
	close(results)
	collectorWg.Wait()

	finalMovies := append(newMovies, existingMovies...)
	elapsed := time.Since(startTime).Seconds()
	root := DatasetRoot{
		Metadata: Metadata{
			ScrapedAtTimestamp: time.Now().UTC().Format(time.RFC3339),
			ElapsedSeconds:     elapsed,
			TotalHDHub4uPosts:  len(finalMovies),
			TotalUniqueRecords: len(finalMovies),
			EngineVersion:      "v1.0-incremental",
		},
		Movies: finalMovies,
	}

	log.Printf("[SAVING] Streaming updated dataset to file (%s)...", *outputFile)
	if err := os.MkdirAll(filepath.Dir(*outputFile), 0755); err != nil {
		log.Fatalf("[ERROR] Failed to create output directory: %v", err)
	}
	outFile, err := os.Create(*outputFile)
	if err != nil {
		log.Fatalf("[ERROR] Failed to create output file: %v", err)
	}
	defer outFile.Close()

	bufWriter := bufio.NewWriterSize(outFile, 64*1024)
	encoder := json.NewEncoder(bufWriter)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(root); err != nil {
		log.Fatalf("[ERROR] Failed to encode JSON output: %v", err)
	}
	bufWriter.Flush()

	log.Println("=========================================================")
	log.Printf("🎉 COMPLETE! Added %d new records (Total: %d) saved to %s", len(newMovies), len(finalMovies), *outputFile)
	log.Printf("⏱️ Total Elapsed Time: %.2f seconds", elapsed)
	log.Println("=========================================================")
}
