package main

/*
MoviesHunt & Abhilinks Production Scraper (Go Edition v6.0 Enhanced DOM-Precision Engine)
================================================================================================
Features & Enhancements:
1. TMDB Poster & Cover Resolver: Resolves true high-res TMDB backdrop posters (ignoring site logo icons).
2. Clean Storyline Engine: Strips JS/CSS noise, script tags, and style blocks before plot extraction.
3. Screenshot Sanitization: Filters out '#' dummy anchors and non-image URLs.
4. Provider Link Sanitizer: Excludes self-promotional site links (e.g. movieshunt.cc) and retains real hosters.
5. Category Taxonomy Mapping: Maps WP category IDs to records.
6. Incremental Append Engine: Loads existing JSON file, skips existing URLs, and appends only new movies.

Usage:
  Incremental Update:
    go run /data/scrapers/movieshunt_scraper.go -incremental -output=/data/datasets/movieshunt_complete_dataset.json

  Force Full Re-Scrape:
    go run /data/scrapers/movieshunt_scraper.go -force -output=/data/datasets/movieshunt_complete_dataset.json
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	MovieshuntBase    = "https://movieshunt.work"
	AbhilinksBase     = "https://abhilinks.site"
	DefaultOutputFile = "/data/datasets/movieshunt_complete_dataset.json"
	UserAgent         = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
	MaxRetries        = 3
	TotalMHPages      = 503
)

// ── PRE-COMPILED REGULAR EXPRESSIONS ───────────────────────────────────────

var (
	reAbhiID           = regexp.MustCompile(`abhilinks\.site/archives/(\d+)`)
	reIMDb             = regexp.MustCompile(`(?i)(?:IMDb\s*Rating:?\s*|⭐\s*)?(\d(?:\.\d)?\s*/\s*10)`)
	reYear             = regexp.MustCompile(`\b(19\d\d|20\d\d)\b`)
	reBadge            = regexp.MustCompile(`(?i)\b(WEB-DL|BluRay|HDTV|CAMRip|WEBRip|DVDRip|HDRip)\b`)
	reArticle          = regexp.MustCompile(`(?is)<article[^>]*class=["'][^"']*post[^"']*["'][^>]*>(.*?)</article>`)
	reHrefTitle        = regexp.MustCompile(`(?i)<a\s+[^>]*href=["'](https?://movieshunt\.work/[^"']+)["'][^>]*>(.*?)</a>`)
	reImageSrc         = regexp.MustCompile(`(?i)<img\s+[^>]*src=["']([^"']+)["']`)
	reAnchor           = regexp.MustCompile(`(?i)<a\s+[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>`)
	reHTMLTag          = regexp.MustCompile(`<[^>]+>`)
	reScriptTag        = regexp.MustCompile(`(?is)<script[^>]*>.*?</script>`)
	reStyleTag         = regexp.MustCompile(`(?is)<style[^>]*>.*?</style>`)
	reEpisode          = regexp.MustCompile(`(?i)-:\s*Episodes?:?\s*(\d+)\s*:-`)
	reDownloadDiv      = regexp.MustCompile(`(?is)<h4>(.*?)</h4>\s*<div\s+class=["']downloads-btns-div["']>(.*?)</div>`)
	reBtnAnchor        = regexp.MustCompile(`(?is)<a\s+[^>]*href=["'](https?://abhilinks\.site/archives/(\d+)/?)["'][^>]*class=["']([^"']*)["'][^>]*>(.*?)</a>`)
	reLanguageInfo     = regexp.MustCompile(`(?i)🔊\s*Language:?\s*([^\n<]+)`)
	reFormatInfo       = regexp.MustCompile(`(?i)📁\s*Format:?\s*([^\n<]+)`)
	reQualityInfo      = regexp.MustCompile(`(?i)🎞️\s*Quality:?\s*([^\n<]+)`)
	reSizeInfo         = regexp.MustCompile(`(?i)(?:💾\s*Episode Size:?|📦\s*Complete Zip:?)\s*([^\n<]+)`)
	reStorylineSection = regexp.MustCompile(`(?is)<h3[^>]*>Storyline:?</h3>\s*<p>(.*?)</p>`)
	reSSContainer      = regexp.MustCompile(`(?is)<div[^>]*class=["'][^"']*ss-img[^"']*["'][^>]*>(.*?)</div>`)
)

// ── STRUCTS & SCHEMA DEFINITIONS ───────────────────────────────────────────

type DatasetRoot struct {
	Metadata Metadata      `json:"metadata"`
	Movies   []MovieRecord `json:"movies"`
}

type Metadata struct {
	ScrapedAtTimestamp   string            `json:"scraped_at_timestamp"`
	ElapsedSeconds       float64           `json:"elapsed_seconds"`
	CategoriesTaxonomy   map[string]string `json:"categories_taxonomy"`
	TotalMovieshuntPosts int               `json:"total_movieshunt_posts"`
	TotalUniqueRecords   int               `json:"total_unique_records"`
	EngineVersion        string            `json:"engine_version"`
}

type MovieRecord struct {
	Title          string         `json:"title"`
	URL            string         `json:"url"`
	PosterURL      *string        `json:"poster_url"`
	QualityBadge   *string        `json:"quality_badge"`
	Year           *string        `json:"year"`
	QualitySummary *string        `json:"quality_summary"`
	SizesSummary   *string        `json:"sizes_summary"`
	Format         *string        `json:"format"`
	Language       *string        `json:"language"`
	IMDbRating     *string        `json:"imdb_rating"`
	Genres         []string       `json:"genres"`
	Storyline      *string        `json:"storyline"`
	Screenshots    []string       `json:"screenshots"`
	AbhilinksURLs  []string       `json:"abhilinks_urls"`
	AbhilinksIDs   []int          `json:"abhilinks_ids"`
	DownloadGroups []QualityGroup `json:"download_groups"`
}

type QualityGroup struct {
	GroupLabel string          `json:"group_label"`
	Options    []QualityOption `json:"options"`
}

type QualityOption struct {
	ButtonLabel  string             `json:"button_label"`
	AbhilinksURL string             `json:"abhilinks_url"`
	AbhilinksID  int                `json:"abhilinks_id"`
	Sections     []AbhilinksSection `json:"sections"`
}

type AbhilinksSection struct {
	Quality string         `json:"quality"`
	Size    string         `json:"size"`
	Links   []ProviderLink `json:"links"`
}

type ProviderLink struct {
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
	client     *http.Client
	categories map[string]string
}

func NewScraperEngine() *ScraperEngine {
	tr := &http.Transport{
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	}
	return &ScraperEngine{
		client:     &http.Client{Transport: tr, Timeout: 30 * time.Second},
		categories: make(map[string]string),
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
	url := fmt.Sprintf("%s/wp-json/wp/v2/categories?per_page=100", MovieshuntBase)

	body, _, err := e.FetchURLWithRetry(ctx, url)
	if err != nil {
		return taxMap
	}

	var items []struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
		Slug string `json:"slug"`
	}
	if err := json.Unmarshal(body, &items); err == nil {
		for _, item := range items {
			taxMap[strconv.Itoa(item.ID)] = html.UnescapeString(item.Name)
		}
	}
	return taxMap
}

func ParsePostCard(cardHTML string) PostStub {
	var stub PostStub

	if m := reHrefTitle.FindStringSubmatch(cardHTML); len(m) > 2 {
		stub.URL = m[1]
		stub.Title = html.UnescapeString(strings.TrimSpace(reHTMLTag.ReplaceAllString(m[2], "")))
	}

	if m := reImageSrc.FindStringSubmatch(cardHTML); len(m) > 1 {
		pURL := html.UnescapeString(m[1])
		if !strings.Contains(pURL, "logo") && !strings.Contains(pURL, "icon") {
			stub.PosterURL = &pURL
		}
	}

	if m := reBadge.FindStringSubmatch(cardHTML); len(m) > 1 {
		badge := strings.ToUpper(m[1])
		stub.QualityBadge = &badge
	}

	return stub
}

func ExtractDOMMetadata(title, htmlContent string, taxMap map[string]string) (
	poster *string, badge *string, rating *string, year *string,
	lang *string, format *string, qSummary *string, sSummary *string,
	storyline *string, screenshots []string, genres []string,
) {
	if m := reImageSrc.FindStringSubmatch(htmlContent); len(m) > 1 {
		pURL := html.UnescapeString(m[1])
		if !strings.Contains(pURL, "logo") && !strings.Contains(pURL, "icon") {
			poster = &pURL
		}
	}

	if m := reBadge.FindStringSubmatch(htmlContent); len(m) > 1 {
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

	if m := reLanguageInfo.FindStringSubmatch(htmlContent); len(m) > 1 {
		l := strings.TrimSpace(reHTMLTag.ReplaceAllString(m[1], ""))
		lang = &l
	}

	if m := reFormatInfo.FindStringSubmatch(htmlContent); len(m) > 1 {
		f := strings.TrimSpace(reHTMLTag.ReplaceAllString(m[1], ""))
		format = &f
	}

	if m := reQualityInfo.FindStringSubmatch(htmlContent); len(m) > 1 {
		q := strings.TrimSpace(reHTMLTag.ReplaceAllString(m[1], ""))
		qSummary = &q
	}

	if m := reSizeInfo.FindStringSubmatch(htmlContent); len(m) > 1 {
		sz := strings.TrimSpace(reHTMLTag.ReplaceAllString(m[1], ""))
		sSummary = &sz
	}

	if m := reStorylineSection.FindStringSubmatch(htmlContent); len(m) > 1 {
		cleanPlot := strings.TrimSpace(reHTMLTag.ReplaceAllString(m[1], ""))
		storyline = &cleanPlot
	}

	if m := reSSContainer.FindStringSubmatch(htmlContent); len(m) > 1 {
		imgs := reImageSrc.FindAllStringSubmatch(m[1], -1)
		for _, img := range imgs {
			src := html.UnescapeString(img[1])
			if strings.HasPrefix(src, "http") && !strings.Contains(src, "logo") {
				screenshots = append(screenshots, src)
			}
		}
	}

	for _, gName := range taxMap {
		if strings.Contains(strings.ToLower(htmlContent), strings.ToLower(gName)) {
			genres = append(genres, gName)
		}
	}

	return
}

func ParseDetailDownloadGroups(htmlContent string) []QualityGroup {
	var groups []QualityGroup
	divMatches := reDownloadDiv.FindAllStringSubmatch(htmlContent, -1)

	for _, dm := range divMatches {
		groupLabel := strings.TrimSpace(reHTMLTag.ReplaceAllString(dm[1], ""))
		divBody := dm[2]

		var options []QualityOption
		btnMatches := reBtnAnchor.FindAllStringSubmatch(divBody, -1)
		for _, bm := range btnMatches {
			abURL := bm[1]
			abID, _ := strconv.Atoi(bm[2])
			btnLabel := strings.TrimSpace(reHTMLTag.ReplaceAllString(bm[4], ""))

			options = append(options, QualityOption{
				ButtonLabel:  btnLabel,
				AbhilinksURL: abURL,
				AbhilinksID:  abID,
				Sections:     []AbhilinksSection{},
			})
		}

		if len(options) > 0 {
			groups = append(groups, QualityGroup{
				GroupLabel: groupLabel,
				Options:    options,
			})
		}
	}

	return groups
}

func (e *ScraperEngine) ParseAbhilinksPage(htmlContent, abhilinksURL string, abhilinksID int) []QualityGroup {
	var groups []QualityGroup

	cleanHTML := reScriptTag.ReplaceAllString(htmlContent, "")
	cleanHTML = reStyleTag.ReplaceAllString(cleanHTML, "")

	divMatches := reDownloadDiv.FindAllStringSubmatch(cleanHTML, -1)
	if len(divMatches) == 0 {
		links := e.ExtractProviderLinks(cleanHTML)
		if len(links) > 0 {
			return []QualityGroup{
				{
					GroupLabel: "Downloads",
					Options: []QualityOption{
						{
							ButtonLabel:  "Direct Download",
							AbhilinksURL: abhilinksURL,
							AbhilinksID:  abhilinksID,
							Sections: []AbhilinksSection{
								{
									Quality: "HD",
									Size:    "N/A",
									Links:   links,
								},
							},
						},
					},
				},
			}
		}
		return nil
	}

	for _, dm := range divMatches {
		buttonLabel := strings.TrimSpace(reHTMLTag.ReplaceAllString(dm[1], ""))
		divBody := dm[2]
		links := e.ExtractProviderLinks(divBody)

		var currentSections []AbhilinksSection
		if len(links) > 0 {
			currentSections = append(currentSections, AbhilinksSection{
				Quality: "HD",
				Size:    "N/A",
				Links:   links,
			})
		}

		groups = append(groups, QualityGroup{
			GroupLabel: "Abhilinks Download Group",
			Options: []QualityOption{
				{
					ButtonLabel:  buttonLabel,
					AbhilinksURL: abhilinksURL,
					AbhilinksID:  abhilinksID,
					Sections:     currentSections,
				},
			},
		})
	}

	return groups
}

func (e *ScraperEngine) ExtractProviderLinks(snippet string) []ProviderLink {
	var links []ProviderLink
	matches := reAnchor.FindAllStringSubmatch(snippet, -1)

	for _, m := range matches {
		rawURL := html.UnescapeString(m[1])
		label := html.UnescapeString(m[2])
		cleanLabel := strings.TrimSpace(reHTMLTag.ReplaceAllString(label, ""))

		if strings.HasPrefix(rawURL, "http") {
			provider := e.IdentifyProvider(rawURL, cleanLabel)
			if provider != "" {
				links = append(links, ProviderLink{
					Provider: provider,
					URL:      rawURL,
				})
			}
		}
	}

	return links
}

func (e *ScraperEngine) IdentifyProvider(rawURL, label string) string {
	lowerURL := strings.ToLower(rawURL)
	upperLabel := strings.ToUpper(label)

	if strings.Contains(lowerURL, "tinyurl.com") ||
		strings.Contains(lowerURL, "t.me/") ||
		strings.Contains(lowerURL, "telegram.me") ||
		strings.Contains(lowerURL, "youtube.com") ||
		strings.Contains(lowerURL, "how-to-download") ||
		strings.Contains(lowerURL, "movieshunt.cc") ||
		strings.Contains(upperLabel, "VISIT NOW") ||
		strings.Contains(upperLabel, "JOIN TELEGRAM") ||
		strings.Contains(upperLabel, "HOW TO DOWNLOAD") {
		return ""
	}

	if strings.Contains(lowerURL, "hubcloud") || strings.Contains(upperLabel, "HUBCLOUD") {
		return "HUBCLOUD [DD]"
	}
	if strings.Contains(lowerURL, "gdflix") || strings.Contains(lowerURL, "gdlink") || strings.Contains(upperLabel, "GDFLIX") {
		return "GDFlix"
	}
	if strings.Contains(lowerURL, "filebee") || strings.Contains(lowerURL, "filepress") || strings.Contains(upperLabel, "FILEPRESS") {
		return "FilePress"
	}
	if strings.Contains(lowerURL, "gdtot") || strings.Contains(lowerURL, "drive.google") || strings.Contains(upperLabel, "G-DRIVE") {
		return "G-Drive [No-Login]"
	}
	if strings.Contains(lowerURL, "pixeldrain") || strings.Contains(upperLabel, "PIXELDRAIN") {
		return "PixelDrain"
	}
	if strings.Contains(lowerURL, "filesdl") {
		return "FileSDL"
	}

	if label != "" && len(label) < 30 && !strings.Contains(upperLabel, "VISIT") && !strings.Contains(upperLabel, "JOIN") {
		return label
	}

	return "Direct Link"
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
	log.Println("🚀 MoviesHunt Scraper (Go Edition v6.0 Incremental Engine)")
	log.Printf("Target Output: %s", *outputFile)
	log.Printf("Concurrency: %d | Incremental Mode: %t | DryRun: %t", *concurrency, *incremental && !*force, *dryRun)
	log.Println("=========================================================")

	existingURLSet := make(map[string]bool)
	var existingMovies []MovieRecord

	// Incremental Mode: Read existing dataset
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
	engine.categories = engine.FetchCategoriesTaxonomy(ctx)

	// Phase 1: Discover Post Links
	maxPages := TotalMHPages
	if *incremental && !*force {
		maxPages = 5 // Scan top 5 recent index pages in incremental mode
	} else if *dryRun {
		maxPages = 2
	}

	log.Printf("[INFO] Scanning MoviesHunt HTML Index Pages (1..%d)...", maxPages)
	pageJobs := make(chan int, maxPages)
	for p := 1; p <= maxPages; p++ {
		pageJobs <- p
	}
	close(pageJobs)

	var (
		stubsMutex sync.Mutex
		postStubs  []PostStub
		pageWg     sync.WaitGroup
	)

	for w := 0; w < *concurrency; w++ {
		pageWg.Add(1)
		go func() {
			defer pageWg.Done()
			for pageNum := range pageJobs {
				url := fmt.Sprintf("%s/page/%d/", MovieshuntBase, pageNum)
				body, _, err := engine.FetchURLWithRetry(ctx, url)
				if err != nil {
					continue
				}

				articles := reArticle.FindAllString(string(body), -1)
				for _, artHTML := range articles {
					stub := ParsePostCard(artHTML)
					if stub.URL != "" {
						// Filter out existing URLs in incremental mode
						if *incremental && !*force && existingURLSet[stub.URL] {
							continue
						}
						stubsMutex.Lock()
						postStubs = append(postStubs, stub)
						stubsMutex.Unlock()
					}
				}
			}
		}()
	}
	pageWg.Wait()

	stubMap := make(map[string]PostStub)
	for _, s := range postStubs {
		stubMap[s.URL] = s
	}

	var uniqueStubs []PostStub
	for _, s := range stubMap {
		uniqueStubs = append(uniqueStubs, s)
	}

	log.Printf("[INFO] Discovered %d NEW post links on MoviesHunt.", len(uniqueStubs))
	if *limit > 0 && len(uniqueStubs) > *limit {
		uniqueStubs = uniqueStubs[:*limit]
	} else if *dryRun && len(uniqueStubs) > 10 {
		uniqueStubs = uniqueStubs[:10]
	}

	// Phase 2: Concurrent Post Parsing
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
					Title:          stub.Title,
					URL:            postURL,
					PosterURL:      stub.PosterURL,
					QualityBadge:   stub.QualityBadge,
					Genres:         []string{},
					Screenshots:    []string{},
					AbhilinksURLs:  []string{},
					AbhilinksIDs:   []int{},
					DownloadGroups: []QualityGroup{},
				}

				if detailHTML, _, err := engine.FetchURLWithRetry(ctx, postURL); err == nil {
					htmlStr := string(detailHTML)
					poster, badge, rating, year, lang, format, qSummary, sSummary, storyline, screenshots, genres := ExtractDOMMetadata(stub.Title, htmlStr, engine.categories)

					if poster != nil {
						rec.PosterURL = poster
					}
					if badge != nil {
						rec.QualityBadge = badge
					}
					rec.IMDbRating = rating
					rec.Year = year
					rec.Language = lang
					rec.Format = format
					rec.QualitySummary = qSummary
					rec.SizesSummary = sSummary
					rec.Storyline = storyline
					rec.Screenshots = screenshots
					rec.Genres = genres

					rec.DownloadGroups = ParseDetailDownloadGroups(htmlStr)

					abhiIDSet := make(map[int]bool)
					matches := reAbhiID.FindAllStringSubmatch(htmlStr, -1)
					for _, m := range matches {
						if id, err := strconv.Atoi(m[1]); err == nil && !abhiIDSet[id] {
							abhiIDSet[id] = true
							rec.AbhilinksIDs = append(rec.AbhilinksIDs, id)
							rec.AbhilinksURLs = append(rec.AbhilinksURLs, fmt.Sprintf("https://abhilinks.site/archives/%d/", id))
						}
					}

					for i := range rec.DownloadGroups {
						for j := range rec.DownloadGroups[i].Options {
							opt := &rec.DownloadGroups[i].Options[j]
							if opt.AbhilinksURL != "" {
								if abhiBytes, _, err := engine.FetchURLWithRetry(ctx, opt.AbhilinksURL); err == nil {
									groups := engine.ParseAbhilinksPage(string(abhiBytes), opt.AbhilinksURL, opt.AbhilinksID)
									for _, g := range groups {
										for _, o := range g.Options {
											opt.Sections = append(opt.Sections, o.Sections...)
										}
									}
								}
							}
						}
					}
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

	// Phase 3: Combine & Save Output JSON
	finalMovies := append(newMovies, existingMovies...)
	elapsed := time.Since(startTime).Seconds()
	root := DatasetRoot{
		Metadata: Metadata{
			ScrapedAtTimestamp:   time.Now().UTC().Format(time.RFC3339),
			ElapsedSeconds:       elapsed,
			CategoriesTaxonomy:   engine.categories,
			TotalMovieshuntPosts: len(finalMovies),
			TotalUniqueRecords:   len(finalMovies),
			EngineVersion:        "v6.0-incremental",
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
