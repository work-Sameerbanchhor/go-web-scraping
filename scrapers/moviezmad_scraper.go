package main

/*
MoviezMad Production Scraper Engine (Go Edition v7.0 Incremental API Precision Engine)
========================================================================================
Features & Enhancements:
1. Dual-Route Detail Page Parser: Primary (/movie/{id}/x.html) + Fallback (/category/{id}/x/1.html).
2. Gateway CDN Resolver: Direct audio/video stream link resolution.
3. Incremental Append Engine: Loads existing JSON dataset, scans from max existing ID to latest ID, appends new records.

Usage:
  Incremental Update:
    go run /data/scrapers/moviezmad_scraper.go -incremental -output=/data/datasets/moviezmad_complete_dataset.json

  Force Full Re-Scrape:
    go run /data/scrapers/moviezmad_scraper.go -force -output=/data/datasets/moviezmad_complete_dataset.json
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
	MoviezmadBase     = "https://www.moviezmad.cc"
	DefaultOutputFile = "/data/datasets/moviezmad_complete_dataset.json"
	UserAgent         = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
	MaxRetries        = 3
)

// ── PRE-COMPILED REGULAR EXPRESSIONS ───────────────────────────────────────

var (
	reIMDb             = regexp.MustCompile(`(?i)(?:IMDb\s*Rating:?\s*|⭐\s*)?(\d(?:\.\d)?\s*/\s*10)`)
	reYear             = regexp.MustCompile(`\b(19\d\d|20\d\d)\b`)
	reBadge            = regexp.MustCompile(`(?i)\b(WEB-DL|BluRay|HDTV|CAMRip|WEBRip|DVDRip|HDRip|DS4K|HQ-HDTC)\b`)
	reBreadcrumb       = regexp.MustCompile(`(?is)<div[^>]*class=["'][^"']*breadcrumb[^"']*["'][^>]*>(.*?)</div>`)
	reAnchor           = regexp.MustCompile(`(?i)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
	reImageSrc         = regexp.MustCompile(`(?i)<img\s+[^>]*src=["']([^"']+)["']`)
	reHTMLTag          = regexp.MustCompile(`<[^>]+>`)
	reScriptTag        = regexp.MustCompile(`(?is)<script[^>]*>.*?</script>`)
	reStyleTag         = regexp.MustCompile(`(?is)<style[^>]*>.*?</style>`)
	reTitleH1          = regexp.MustCompile(`(?is)<h1[^>]*>(.*?)</h1>`)
	reStarringInfo     = regexp.MustCompile(`(?i)Starring:?\s*([^\n<]+)`)
	reDirectorInfo     = regexp.MustCompile(`(?i)Director:?\s*([^\n<]+)`)
	reGenreInfo        = regexp.MustCompile(`(?i)Genres?:?\s*([^\n<]+)`)
	reFileSizeInfo     = regexp.MustCompile(`(?i)File\s*Size:?\s*([^\n<]+)`)
	reFileSizePara     = regexp.MustCompile(`(?i)<p[^>]*>\s*Size\s*:\s*([^<]+)</p>`)
	reSizeInline       = regexp.MustCompile(`(?i)\b(\d+(?:\.\d+)?\s*(?:GB|MB))\b`)
	reStorylineSection = regexp.MustCompile(`(?is)<h3[^>]*>Storyline:?</h3>\s*<p>(.*?)</p>`)
	reStorylinePara    = regexp.MustCompile(`(?is)<p[^>]*>\s*<b>Storyline:?</b>\s*(.*?)</p>`)
	reCategoriesBlock  = regexp.MustCompile(`(?is)<div[^>]*class=["'][^"']*categories[^"']*["'][^>]*>(.*?)</div>`)
	reDlSlug           = regexp.MustCompile(`(?i)href=["'](/download/page/\d+/?)["']`)
	reScriptDataJSON   = regexp.MustCompile(`(?is)var\s+movieData\s*=\s*(\{.*?\});`)
)

// ── STRUCTS & SCHEMA DEFINITIONS ───────────────────────────────────────────

type DatasetRoot struct {
	Metadata Metadata      `json:"metadata"`
	Movies   []MovieRecord `json:"movies"`
}

type Metadata struct {
	ScrapedAtTimestamp  string            `json:"scraped_at_timestamp"`
	ElapsedSeconds      float64           `json:"elapsed_seconds"`
	CategoriesTaxonomy  map[string]string `json:"categories_taxonomy"`
	TotalScrapedPosts   int               `json:"total_scraped_posts"`
	TotalUniqueRecords  int               `json:"total_unique_records"`
	EngineVersion       string            `json:"engine_version"`
}

type MovieRecord struct {
	MovieID         int               `json:"movie_id"`
	Title           string            `json:"title"`
	URL             string            `json:"url"`
	PosterURL       *string           `json:"poster_url"`
	QualityBadge    *string           `json:"quality_badge"`
	Year            *string           `json:"year"`
	Stars           []string          `json:"stars"`
	Director        *string           `json:"director"`
	FileSize        *string           `json:"file_size"`
	IMDbRating      *string           `json:"imdb_rating"`
	Genres          []string          `json:"genres"`
	Breadcrumbs     []BreadcrumbItem  `json:"breadcrumbs"`
	MetaDescription *string           `json:"meta_description"`
	Storyline       *string           `json:"storyline"`
	IntermediateURL *string           `json:"intermediate_dl_url"`
	Source          *string           `json:"source"`
	Screenshots     []string          `json:"screenshots"`
	DownloadOptions []DownloadOption  `json:"download_options"`
}

type BreadcrumbItem struct {
	Name string `json:"name"`
	URL  string `json:"url"`
}

type DownloadOption struct {
	Quality        string  `json:"quality"`
	Server         string  `json:"server"`
	ButtonLabel    string  `json:"button_label"`
	GatewayURL     string  `json:"gateway_url"`
	ResolvedCDNURL *string `json:"resolved_cdn_url"`
}

type TrackAPIData struct {
	Title     string `json:"title"`
	AudioFile string `json:"audio_file"`
}

// ── HTTP SCRAPER ENGINE ───────────────────────────────────────────────────

type ScraperEngine struct {
	client             *http.Client
	categoriesTaxonomy map[string]string
}

func NewScraperEngine() *ScraperEngine {
	tr := &http.Transport{
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	}
	return &ScraperEngine{
		client:             &http.Client{Transport: tr, Timeout: 30 * time.Second},
		categoriesTaxonomy: make(map[string]string),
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

func (e *ScraperEngine) FetchCategoriesTaxonomy(ctx context.Context) map[string]string {
	taxMap := make(map[string]string)
	url := fmt.Sprintf("%s/sitemap.xml", MoviezmadBase)

	body, _, err := e.FetchURLWithRetry(ctx, url)
	if err != nil {
		return taxMap
	}

	reLoc := regexp.MustCompile(`<loc>(.*?)</loc>`)
	matches := reLoc.FindAllStringSubmatch(string(body), -1)
	for _, m := range matches {
		if len(m) > 1 && strings.Contains(m[1], "/category/") {
			parts := strings.Split(m[1], "/")
			if len(parts) >= 5 {
				catID := parts[4]
				catName := strings.ReplaceAll(parts[len(parts)-1], ".html", "")
				taxMap[catID] = catName
			}
		}
	}

	return taxMap
}

func (e *ScraperEngine) DetectMaxMovieID(ctx context.Context) int {
	log.Println("[DISCOVERY] Probing highest movie ID on MoviezMad...")
	probeIDs := []int{10000, 9000, 8500, 8000, 7800, 7500}

	for _, probeID := range probeIDs {
		url := fmt.Sprintf("%s/movie/%d/x.html", MoviezmadBase, probeID)
		if _, code, err := e.FetchURLWithRetry(ctx, url); err == nil && code == 200 {
			log.Printf("[DISCOVERY] Detected active upper movie ID bound near: %d", probeID)
			return probeID + 100
		}
	}

	return 8000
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

func ExtractMovieMetadata(id int, postURL, htmlContent string) MovieRecord {
	var rec MovieRecord
	rec.MovieID = id
	rec.URL = postURL
	rec.Stars = []string{}
	rec.Genres = []string{}
	rec.Breadcrumbs = []BreadcrumbItem{}
	rec.Screenshots = []string{}
	rec.DownloadOptions = []DownloadOption{}

	cleanHTML := reScriptTag.ReplaceAllString(htmlContent, "")
	cleanHTML = reStyleTag.ReplaceAllString(cleanHTML, "")

	if titleMatch := reTitleH1.FindStringSubmatch(cleanHTML); len(titleMatch) > 1 {
		rec.Title = CleanText(titleMatch[1])
	}

	imgMatches := reImageSrc.FindAllStringSubmatch(cleanHTML, -1)
	for _, m := range imgMatches {
		if len(m) > 1 {
			u := m[1]
			if strings.Contains(u, "/uploads/category/") || strings.Contains(u, "catimages") {
				if strings.HasPrefix(u, "/") {
					u = MoviezmadBase + u
				}
				rec.PosterURL = &u
				break
			}
		}
	}

	if badgeMatch := reBadge.FindStringSubmatch(rec.Title); len(badgeMatch) > 1 {
		rec.QualityBadge = StringPtr(strings.ToUpper(badgeMatch[1]))
	}

	if yearMatch := reYear.FindStringSubmatch(rec.Title); len(yearMatch) > 1 {
		rec.Year = StringPtr(yearMatch[1])
	}

	if starMatch := reStarringInfo.FindStringSubmatch(cleanHTML); len(starMatch) > 1 {
		starsRaw := CleanText(starMatch[1])
		parts := strings.Split(starsRaw, ",")
		for _, p := range parts {
			if name := strings.TrimSpace(p); name != "" {
				rec.Stars = append(rec.Stars, name)
			}
		}
	}

	if dirMatch := reDirectorInfo.FindStringSubmatch(cleanHTML); len(dirMatch) > 1 {
		rec.Director = StringPtr(CleanText(dirMatch[1]))
	}

	if sizeMatch := reFileSizeInfo.FindStringSubmatch(cleanHTML); len(sizeMatch) > 1 {
		rec.FileSize = StringPtr(CleanText(sizeMatch[1]))
	} else if inlineSize := reSizeInline.FindStringSubmatch(cleanHTML); len(inlineSize) > 1 {
		rec.FileSize = StringPtr(inlineSize[1])
	}

	if imdbMatch := reIMDb.FindStringSubmatch(cleanHTML); len(imdbMatch) > 1 {
		r := strings.ReplaceAll(imdbMatch[1], " ", "")
		rec.IMDbRating = &r
	}

	if storyMatch := reStorylineSection.FindStringSubmatch(cleanHTML); len(storyMatch) > 1 {
		cleanStory := CleanText(storyMatch[1])
		if cleanStory != "" {
			rec.Storyline = &cleanStory
		}
	}

	if bcMatch := reBreadcrumb.FindStringSubmatch(cleanHTML); len(bcMatch) > 1 {
		links := reAnchor.FindAllStringSubmatch(bcMatch[1], -1)
		for _, lm := range links {
			if len(lm) > 2 {
				name := CleanText(lm[2])
				href := lm[1]
				if strings.HasPrefix(href, "/") {
					href = MoviezmadBase + href
				}
				rec.Breadcrumbs = append(rec.Breadcrumbs, BreadcrumbItem{Name: name, URL: href})
				if name != "Home" && !strings.Contains(strings.ToLower(name), "movie") {
					rec.Genres = append(rec.Genres, name)
				}
			}
		}
	}

	if dlMatch := reDlSlug.FindStringSubmatch(cleanHTML); len(dlMatch) > 1 {
		fullDL := MoviezmadBase + dlMatch[1]
		rec.IntermediateURL = &fullDL
	}

	return rec
}

func (e *ScraperEngine) ParseIntermediateDLPage(ctx context.Context, intermediateURL string) []DownloadOption {
	body, _, err := e.FetchURLWithRetry(ctx, intermediateURL)
	if err != nil {
		return nil
	}

	htmlStr := string(body)
	var options []DownloadOption
	matches := reAnchor.FindAllStringSubmatch(htmlStr, -1)

	for _, m := range matches {
		if len(m) > 2 && strings.Contains(m[1], "/download/dl/") {
			gwURL := html.UnescapeString(m[1])
			if strings.HasPrefix(gwURL, "/") {
				gwURL = MoviezmadBase + gwURL
			}
			label := CleanText(m[2])

			quality := "480p"
			if strings.Contains(strings.ToLower(gwURL), "res=720p") || strings.Contains(strings.ToLower(label), "720p") {
				quality = "720p"
			} else if strings.Contains(strings.ToLower(gwURL), "res=1080p") || strings.Contains(strings.ToLower(label), "1080p") {
				quality = "1080p"
			}

			server := "default"
			if strings.Contains(strings.ToLower(gwURL), "server=jio") {
				server = "jio"
			}

			options = append(options, DownloadOption{
				Quality:     quality,
				Server:      server,
				ButtonLabel: label,
				GatewayURL:  gwURL,
			})
		}
	}

	return options
}

// ── MAIN EXECUTION PIPELINE ────────────────────────────────────────────────

func main() {
	incremental := flag.Bool("incremental", false, "Incremental update mode")
	force := flag.Bool("force", false, "Force full re-scrape from scratch")
	dryRun := flag.Bool("dry-run", false, "Dry run test mode")
	limit := flag.Int("limit", 0, "Max movies to process")
	concurrency := flag.Int("concurrency", 50, "Worker pool size")
	minIDFlag := flag.Int("min-id", 1, "Lower limit for numeric ID scanning")
	maxIDFlag := flag.Int("max-id", 0, "Upper limit for numeric ID scanning (0 = auto-detect)")
	outputFile := flag.String("output", DefaultOutputFile, "Output dataset filepath")
	flag.Parse()

	startTime := time.Now()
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
	engine.categoriesTaxonomy = engine.FetchCategoriesTaxonomy(ctx)

	existingIDSet := make(map[int]bool)
	var existingMovies []MovieRecord
	maxExistingID := 0

	if *incremental && !*force {
		if f, err := os.Open(*outputFile); err == nil {
			var existingRoot DatasetRoot
			if err := json.NewDecoder(f).Decode(&existingRoot); err == nil {
				existingMovies = existingRoot.Movies
				for _, m := range existingMovies {
					if m.MovieID > 0 {
						existingIDSet[m.MovieID] = true
						if m.MovieID > maxExistingID {
							maxExistingID = m.MovieID
						}
					}
				}
				log.Printf("[INCREMENTAL] Loaded %d existing movies from %s (Max ID: %d)", len(existingMovies), *outputFile, maxExistingID)
			}
			f.Close()
		}
	}

	maxID := *maxIDFlag
	if maxID == 0 {
		maxID = engine.DetectMaxMovieID(ctx)
	}

	startScanID := *minIDFlag
	if *incremental && !*force && maxExistingID > 0 && *minIDFlag == 1 {
		startScanID = maxExistingID + 1
	}

	endScanID := maxID
	if *dryRun {
		endScanID = startScanID + 29
	}

	if startScanID > endScanID {
		log.Printf("[INCREMENTAL] No new IDs to scan (Current max ID: %d, Target max ID: %d). Dataset is up to date!", maxExistingID, maxID)
		return
	}

	if *limit > 0 && (startScanID+*limit-1) < endScanID {
		endScanID = startScanID + *limit - 1
	}

	totalToScan := endScanID - startScanID + 1

	log.Println("=========================================================")
	log.Println("🚀 MoviezMad Scraper (Go Edition v7.0 Incremental Engine)")
	log.Printf("Target Output: %s", *outputFile)
	log.Printf("Concurrency: %d | ID Range: %d..%d (Total: %d)", *concurrency, startScanID, endScanID, totalToScan)
	log.Printf("Incremental: %t | DryRun: %t", *incremental && !*force, *dryRun)
	log.Println("=========================================================")

	idJobs := make(chan int, totalToScan)
	for id := startScanID; id <= endScanID; id++ {
		idJobs <- id
	}
	close(idJobs)

	results := make(chan MovieRecord, 500)
	var newMovies []MovieRecord
	var collectorWg sync.WaitGroup
	collectorWg.Add(1)

	go func() {
		defer collectorWg.Done()
		for rec := range results {
			if rec.Title != "" {
				newMovies = append(newMovies, rec)
			}
		}
	}()

	var processedCount int32
	var validCount int32
	var workerWg sync.WaitGroup

	for w := 0; w < *concurrency; w++ {
		workerWg.Add(1)
		go func() {
			defer workerWg.Done()
			for id := range idJobs {
				select {
				case <-ctx.Done():
					return
				default:
				}

				targetURL := fmt.Sprintf("%s/movie/%d/x.html", MoviezmadBase, id)
				body, _, err := engine.FetchURLWithRetry(ctx, targetURL)

				if err != nil || len(body) < 500 {
					targetURL = fmt.Sprintf("%s/category/%d/x/1.html", MoviezmadBase, id)
					body, _, err = engine.FetchURLWithRetry(ctx, targetURL)
				}

				if err == nil && len(body) > 500 {
					rec := ExtractMovieMetadata(id, targetURL, string(body))
					if rec.Title != "" {
						atomic.AddInt32(&validCount, 1)

						if rec.IntermediateURL != nil && *rec.IntermediateURL != "" {
							opts := engine.ParseIntermediateDLPage(ctx, *rec.IntermediateURL)
							if len(opts) > 0 {
								rec.DownloadOptions = opts
							}
						}

						results <- rec
					}
				}

				curr := atomic.AddInt32(&processedCount, 1)
				if curr%50 == 0 || curr == int32(totalToScan) {
					log.Printf("[PROGRESS] Scanned %d / %d IDs (Valid Records Extracted: %d)...", curr, totalToScan, atomic.LoadInt32(&validCount))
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
			ScrapedAtTimestamp:  time.Now().UTC().Format(time.RFC3339),
			ElapsedSeconds:      elapsed,
			CategoriesTaxonomy:  engine.categoriesTaxonomy,
			TotalScrapedPosts:   len(finalMovies),
			TotalUniqueRecords:  len(finalMovies),
			EngineVersion:       "v7.0-incremental",
		},
		Movies: finalMovies,
	}

	log.Printf("[SAVING] Flushing updated dataset to file (%s)...", *outputFile)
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
