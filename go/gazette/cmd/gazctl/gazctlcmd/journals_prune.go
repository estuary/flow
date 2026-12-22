package gazctlcmd

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/estuary/flow/go/gazette/broker/client"
	"github.com/estuary/flow/go/gazette/broker/fragment"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
)

type cmdJournalsPrune struct {
	pruneConfig
	FloorLabel string `long:"floor-label" description:"Prune fragments below the offset held by this journal label, rather than by age"`
}

func init() {
	CommandRegistry.AddCommand("journals", "prune", "Deletes fragments older than the configured retention, or below a labeled offset", `
Deletes fragments across all configured fragment stores of matching journals that are older than the configured retention. Journals without a retention are skipped.

With --floor-label, age is ignored. That label of each journal holds an offset in hexadecimal, and fragments which end at or before it are deleted. A journal is skipped if it has no such label, or if the fragment at that offset is not in storage yet.

There is a caveat when pruning journals. For a given journal, there could be multiple fragments covering the same offset. These fragments contain identical data at a given offset, but the brokers are tracking only the largest fragment, i.e. the fragment that covers the largest span of offsets. As a result, the prune command will delete only this tracked fragment, leaving the smaller fragments untouched. As a workaround, operators can wait for the fragment listing to refresh and prune the journals again.

Use --selector to supply a LabelSelector to select journals to prune.
See "journals list --help" for details and examples.
`, &cmdJournalsPrune{})
}

func (cmd *cmdJournalsPrune) Execute([]string) error {
	startup(JournalsCfg.BaseConfig)
	var ctx = context.Background()
	var rjc = JournalsCfg.Broker.MustRoutedJournalClient(ctx)

	var resp = listJournals(rjc, cmd.Selector)
	if len(resp.Journals) == 0 {
		log.WithField("selector", cmd.Selector).Warn("no journals match selector")
	}

	var m = journalsPruneMetrics{journalsTotal: len(resp.Journals)}
	var now = time.Now()

	var mu sync.Mutex // Guards the counts updated by `group`.
	var group errgroup.Group
	group.SetLimit(32) // Same as shards prune.

	for _, j := range resp.Journals {
		if !checkRecoveryLogStoresHealth(ctx, rjc, j.Spec.Name) {
			m.journalsFailed++
			continue
		}
		var listCtx, cancel = context.WithTimeout(ctx, time.Minute)
		var resp, err = client.ListAllFragments(listCtx, rjc, pb.FragmentsRequest{Journal: j.Spec.Name})
		cancel()

		if errors.Is(err, client.ErrSuspended) {
			continue
		} else if err != nil {
			log.WithFields(log.Fields{"journal": j.Spec.Name, "err": err}).Warn("failed to list fragments (skipping journal)")
			m.journalsFailed++
			continue
		}

		var prunable = cmd.prunableFragments(j.Spec, resp.Fragments, now, &m)
		if len(prunable) > 0 {
			m.journalsPruned++
		}
		for _, f := range prunable {
			log.WithFields(log.Fields{
				"journal": f.Journal,
				"name":    f.ContentName(),
				"size":    f.ContentLength(),
				"mod":     f.ModTime,
			}).Info("pruning fragment")

			group.Go(func() error {
				var err error
				if !cmd.DryRun {
					err = removeFragment(ctx, f)
				}

				mu.Lock()
				defer mu.Unlock()

				if err == nil {
					m.fragmentsPruned++
					m.bytesPruned += int(f.End - f.Begin)
				} else if fragment.IsAuthError(f, err) {
					log.WithFields(log.Fields{"fragment": f, "err": err}).Warn("no permission to remove fragment (skipping)")
					m.permissionDenied++
				} else {
					log.WithFields(log.Fields{"fragment": f, "err": err}).Warn("failed to remove fragment (skipping)")
					m.failedToRemove++
				}
				return nil
			})
		}
	}
	_ = group.Wait()
	logJournalsPruneMetrics(m)

	if m.journalsFailed+m.failedToRemove > 0 {
		log.Fatal("failed to list or remove some fragments")
	}
	return nil
}

type journalsPruneMetrics struct {
	journalsTotal  int
	journalsPruned int
	journalsFailed int

	fragmentsTotal   int
	fragmentsPruned  int
	failedToRemove   int
	permissionDenied int

	// For bytesTotal and bytesPruned, the bytes refer to the size of the
	// content written into the journals. This is likely different from the
	// sum of the fragment file sizes in the backing store due to framing and
	// compression.
	bytesTotal, bytesPruned int
}

func logJournalsPruneMetrics(metrics journalsPruneMetrics) {
	log.WithFields(log.Fields{
		"journalsTotal":  metrics.journalsTotal,
		"journalsPruned": metrics.journalsPruned,
		"journalsFailed": metrics.journalsFailed,

		"fragmentsTotal":   metrics.fragmentsTotal,
		"fragmentsPruned":  metrics.fragmentsPruned,
		"failedToRemove":   metrics.failedToRemove,
		"permissionDenied": metrics.permissionDenied,
		"fragmentsKept":    metrics.fragmentsTotal - metrics.fragmentsPruned,

		"bytesTotal":  metrics.bytesTotal,
		"bytesPruned": metrics.bytesPruned,
		"bytesKept":   metrics.bytesTotal - metrics.bytesPruned,
	}).Info("finished pruning all journals")
}

// prunableFragments returns stored fragments which are below the floor, or are too old if there's no --floor-label.
func (cmd *cmdJournalsPrune) prunableFragments(spec pb.JournalSpec, fragments []pb.FragmentsResponse__Fragment, now time.Time, metrics *journalsPruneMetrics) []pb.Fragment {
	var retention = spec.Fragment.Retention
	var floor, err = strconv.ParseInt(spec.LabelSet.ValueOf(cmd.FloorLabel), 16, 64)
	var floorCovered bool

	var prunable = make([]pb.Fragment, 0)
	for _, f := range fragments {
		var spec = f.Spec
		metrics.fragmentsTotal++
		metrics.bytesTotal += int(spec.End - spec.Begin)
		if spec.ModTime == 0 {
			continue // Not in storage yet.
		}
		if cmd.FloorLabel == "" {
			if retention > 0 && now.Sub(time.Unix(spec.ModTime, 0)) >= retention {
				prunable = append(prunable, spec)
			}
		} else if spec.End <= floor {
			prunable = append(prunable, spec)
		} else if spec.Begin <= floor {
			floorCovered = true
		}
	}

	if cmd.FloorLabel != "" && (err != nil || !floorCovered) { // Else we might delete everything in storage.
		log.WithFields(log.Fields{"journal": spec.Name, "floor": floor, "err": err}).
			Info("skipping journal: no stored fragment covers its floor")
		return nil
	}

	log.WithFields(log.Fields{
		"journal":  spec.Name,
		"total":    len(fragments),
		"prunable": len(prunable),
	}).Info("fetched prunable fragments")

	return prunable
}
