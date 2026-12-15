package markers

import (
	"context"
	"fmt"

	"github.com/uug-ai/models/pkg/models"
	"golang.org/x/sync/errgroup"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

// denormBatch accumulates the denormalised side effects of one or more markers
// — the option vocabularies, the per-occurrence *_ranges documents and the
// media tagging — so they can be flushed with ONE command per collection
// regardless of how many markers were added.
//
// It exists because the cost of a marker write is round trips, not bytes: on a
// remote Atlas cluster every command costs ~75 ms, and a recording with twenty
// tracked objects used to pay five serial commands per marker (a hundred round
// trips, eight seconds) for writes that were largely identical — the same
// "pedestrian" option, the same "classification" category and the same media
// document, upserted once per track. Collapsing them here means an option is
// upserted once per distinct value, a media document receives one update that
// carries every marker's names and summary entries, and the ranges go out as a
// single bulk per collection.
//
// The accumulator is order-preserving: the first marker that mentions a value
// decides the order in which options are written, and summary entries are
// pushed in the order the markers were added, so the capped markerSummary array
// keeps the same "most recent last" shape a sequence of single writes produced.
type denormBatch struct {
	now int64

	markerOptions   optionSet
	tagOptions      optionSet
	eventOptions    optionSet
	categoryOptions optionSet

	markerRanges []any
	tagRanges    []any
	eventRanges  []any

	// media collects one update per distinct recording link (key + tenant
	// scope); overlap keeps the markers that name no recording at all, whose
	// fallback filter is a per-marker time window and cannot be merged.
	media      []*mediaUpdate
	mediaIndex map[string]*mediaUpdate
	overlap    []models.Marker
}

func newDenormBatch(now int64) *denormBatch {
	return &denormBatch{
		now:        now,
		mediaIndex: map[string]*mediaUpdate{},
	}
}

// optionSet is an insertion-ordered set of option upserts keyed by the option's
// identity (value within its organisation and project). Categories attached to
// the same marker name by different markers are unioned, mirroring what the
// $addToSet of consecutive single writes would have produced.
type optionSet struct {
	order   []string
	entries map[string]*optionEntry
}

type optionEntry struct {
	marker      models.Marker // tenant scope for the filter and the $set
	value       string
	categories  []string
	categorySet map[string]struct{}
}

func optionKey(marker models.Marker, value string) string {
	project := ""
	if marker.ProjectId != nil {
		project = marker.ProjectId.Hex()
	}
	return value + "\x00" + marker.OrganisationId + "\x00" + project
}

func (s *optionSet) add(marker models.Marker, value string, categories []string) {
	if value == "" {
		return
	}
	if s.entries == nil {
		s.entries = map[string]*optionEntry{}
	}
	key := optionKey(marker, value)
	entry, ok := s.entries[key]
	if !ok {
		entry = &optionEntry{marker: marker, value: value, categorySet: map[string]struct{}{}}
		s.entries[key] = entry
		s.order = append(s.order, key)
	}
	for _, category := range categories {
		if category == "" {
			continue
		}
		if _, seen := entry.categorySet[category]; seen {
			continue
		}
		entry.categorySet[category] = struct{}{}
		entry.categories = append(entry.categories, category)
	}
}

// models renders the set as upserts. withCategories is true only for the marker
// option vocabulary, which is the one that carries a categories array; the tag,
// event and category vocabularies are flat.
func (s *optionSet) models(now int64, withCategories bool) []mongo.WriteModel {
	if len(s.order) == 0 {
		return nil
	}
	out := make([]mongo.WriteModel, 0, len(s.order))
	for _, key := range s.order {
		entry := s.entries[key]
		update := bson.M{
			"$setOnInsert": bson.M{
				"value":          entry.value,
				"text":           entry.value,
				"organisationId": entry.marker.OrganisationId,
				"createdAt":      now,
			},
			"$set": optionSetDoc(now, entry.marker.ProjectId),
		}
		if withCategories {
			categories := entry.categories
			if categories == nil {
				categories = []string{}
			}
			update["$addToSet"] = bson.M{
				"categories": bson.M{"$each": categories},
			}
		}
		up := mongo.NewUpdateOneModel()
		up.SetFilter(optionUpsertFilter(entry.marker, entry.value))
		up.SetUpdate(update)
		up.SetUpsert(true)
		out = append(out, up)
	}
	return out
}

// mediaUpdate is the merged $addToSet / $push for one recording link.
type mediaUpdate struct {
	filter        bson.M
	markerNames   []string
	tagNames      []string
	eventNames    []string
	categoryNames []string
	seen          map[string]struct{}
	summaries     []bson.M
}

func (m *mediaUpdate) addNames(dst *[]string, kind string, names []string) {
	for _, name := range names {
		key := kind + "\x00" + name
		if _, ok := m.seen[key]; ok {
			continue
		}
		m.seen[key] = struct{}{}
		*dst = append(*dst, name)
	}
}

// update renders the merged media update, or false when nothing is to be
// written (a marker that carried no name, tag, event, category or summary).
func (m *mediaUpdate) update() (bson.M, bool) {
	addToSet := bson.M{}
	if len(m.markerNames) > 0 {
		addToSet["markerNames"] = bson.M{"$each": m.markerNames}
	}
	if len(m.tagNames) > 0 {
		addToSet["tagNames"] = bson.M{"$each": m.tagNames}
	}
	if len(m.eventNames) > 0 {
		addToSet["eventNames"] = bson.M{"$each": m.eventNames}
	}
	if len(m.categoryNames) > 0 {
		addToSet["categoryNames"] = bson.M{"$each": m.categoryNames}
	}
	update := bson.M{}
	if len(addToSet) > 0 {
		update["$addToSet"] = addToSet
	}
	if len(m.summaries) > 0 {
		// $slice bounds the array so busy devices can't grow a media doc without
		// limit (keeps the most recent markerSummaryMaxEntries entries).
		update["$push"] = bson.M{
			"markerSummary": bson.M{
				"$each":  m.summaries,
				"$slice": -markerSummaryMaxEntries,
			},
		}
	}
	if len(update) == 0 {
		return nil, false
	}
	return update, true
}

// mediaUpdateFor returns the accumulator for one recording link, creating it on
// first use. The key is the link filter's identity: the recording key plus the
// marker's tenant scope, since two markers from different tenants naming the
// same key must stay separate updates.
func (b *denormBatch) mediaUpdateFor(marker models.Marker, mediaKey string) *mediaUpdate {
	project := ""
	if marker.ProjectId != nil {
		project = marker.ProjectId.Hex()
	}
	key := mediaKey + "\x00" + marker.DeviceId + "\x00" + marker.OrganisationId + "\x00" + project
	if m, ok := b.mediaIndex[key]; ok {
		return m
	}
	m := &mediaUpdate{filter: mediaLinkFilter(marker, mediaKey), seen: map[string]struct{}{}}
	b.mediaIndex[key] = m
	b.media = append(b.media, m)
	return m
}

// add records a marker's side effects. The marker must already carry its
// resolved project (see resolveMarkerProject); the batch does not resolve it.
func (b *denormBatch) add(marker models.Marker) {
	now := b.now

	if marker.Name != "" {
		categoryNames := make([]string, 0, len(marker.Categories))
		for _, cat := range marker.Categories {
			if cat.Name != "" {
				categoryNames = append(categoryNames, cat.Name)
			}
		}
		b.markerOptions.add(marker, marker.Name, categoryNames)
		b.markerRanges = append(b.markerRanges, rangeDoc(bson.M{
			"value":          marker.Name,
			"text":           marker.Name,
			"organisationId": marker.OrganisationId,
			"start":          marker.StartTimestamp,
			"end":            marker.EndTimestamp,
			"deviceId":       marker.DeviceId,
			"groupId":        marker.GroupId,
			"createdAt":      now,
		}, marker.ProjectId))
	}

	for _, tag := range marker.Tags {
		if tag.Name == "" {
			continue
		}
		b.tagOptions.add(marker, tag.Name, nil)
		b.tagRanges = append(b.tagRanges, rangeDoc(bson.M{
			"value":          tag.Name,
			"text":           tag.Name,
			"organisationId": marker.OrganisationId,
			"start":          marker.StartTimestamp,
			"end":            marker.EndTimestamp,
			"deviceId":       marker.DeviceId,
			"groupId":        marker.GroupId,
			"createdAt":      now,
		}, marker.ProjectId))
	}

	for _, event := range marker.Events {
		if event.Name == "" {
			continue
		}
		b.eventOptions.add(marker, event.Name, nil)
		b.eventRanges = append(b.eventRanges, rangeDoc(bson.M{
			"value":          event.Name,
			"text":           event.Name,
			"organisationId": marker.OrganisationId,
			"start":          event.StartTimestamp,
			"end":            event.EndTimestamp,
			"deviceId":       marker.DeviceId,
			"groupId":        marker.GroupId,
			"createdAt":      now,
			"updatedAt":      now,
		}, marker.ProjectId))
	}

	for _, category := range marker.Categories {
		b.categoryOptions.add(marker, category.Name, nil)
	}

	// Media tagging: denormalise the marker/tag/event names onto the media docs
	// so the frontend can list them without a join. A marker that names its
	// recording(s) (media.videoFile keys) is merged into that recording's single
	// update; one that names nothing falls back to a per-marker overlap update
	// at flush time (see flushMedia).
	if len(marker.MediaKeys) == 0 {
		b.overlap = append(b.overlap, marker)
		return
	}
	markerNames, tagNames, eventNames, categoryNames := markerDenormNames(marker)
	summary, hasSummary := markerSummaryEntry(marker)
	for _, key := range marker.MediaKeys {
		if key == "" {
			continue
		}
		m := b.mediaUpdateFor(marker, key)
		m.addNames(&m.markerNames, "marker", markerNames)
		m.addNames(&m.tagNames, "tag", tagNames)
		m.addNames(&m.eventNames, "event", eventNames)
		m.addNames(&m.categoryNames, "category", categoryNames)
		if hasSummary {
			m.summaries = append(m.summaries, summary)
		}
	}
}

// flush writes the accumulated side effects, one command per non-empty
// collection, and sends those commands concurrently: the four option
// vocabularies, the three range collections and the media updates touch
// disjoint collections (or disjoint media documents) and none of them depends
// on another's result, so the batch costs one round trip of wall-clock time
// rather than eight. The first failure cancels the rest and is returned;
// every write is idempotent, so a retry of the whole batch converges.
//
// idempotent selects the *_ranges write mode (see writeRanges). mediaIds is
// the legacy by-id authoring path of AddMarkerToMongodb and applies to markers
// that name no recording key.
func (b *denormBatch) flush(ctx context.Context, db *mongo.Database, idempotent bool, mediaIds []string) error {
	g, ctx := errgroup.WithContext(ctx)
	run := func(what string, write func(ctx context.Context) error) {
		g.Go(func() error {
			if err := write(ctx); err != nil {
				return fmt.Errorf("failed to %s: %w", what, err)
			}
			return nil
		})
	}

	run("upsert marker options", func(ctx context.Context) error {
		return bulkUpsert(ctx, db.Collection(MARKER_OPTIONS_COLLECTION), b.markerOptions.models(b.now, true))
	})
	run("write marker ranges", func(ctx context.Context) error {
		return writeRanges(ctx, db.Collection(MARKER_OPTION_RANGES_COLLECTION), b.markerRanges, idempotent)
	})
	run("upsert tag options", func(ctx context.Context) error {
		return bulkUpsert(ctx, db.Collection(MARKER_TAG_OPTIONS_COLLECTION), b.tagOptions.models(b.now, false))
	})
	run("write tag ranges", func(ctx context.Context) error {
		return writeRanges(ctx, db.Collection(MARKER_TAG_OPTION_RANGES_COLLECTION), b.tagRanges, idempotent)
	})
	run("upsert event options", func(ctx context.Context) error {
		return bulkUpsert(ctx, db.Collection(MARKER_EVENT_OPTIONS_COLLECTION), b.eventOptions.models(b.now, false))
	})
	run("write event ranges", func(ctx context.Context) error {
		return writeRanges(ctx, db.Collection(MARKER_EVENT_OPTION_RANGES_COLLECTION), b.eventRanges, idempotent)
	})
	run("upsert category options", func(ctx context.Context) error {
		return bulkUpsert(ctx, db.Collection(MARKER_CATEGORY_OPTIONS_COLLECTION), b.categoryOptions.models(b.now, false))
	})
	b.flushMedia(run, db.Collection(MEDIA_COLLECTION), mediaIds)

	return g.Wait()
}

func bulkUpsert(ctx context.Context, col *mongo.Collection, writeModels []mongo.WriteModel) error {
	if len(writeModels) == 0 {
		return nil
	}
	_, err := col.BulkWrite(ctx, writeModels)
	return err
}

// flushMedia schedules the media updates on the batch's group. It resolves the
// recording(s) each marker belongs to in one of three ways, in priority order:
//
//  1. Explicit media keys on the marker (authoritative). The producer knows
//     exactly which recording(s) the marker was derived from (media.videoFile),
//     so stamp those recordings directly — scoped to the marker's device and
//     organisation so a caller can only tag media it owns, and with NO
//     timestamp guard, since the key is the source of truth (immune to
//     timing/fps drift). Markers sharing a recording share ONE update.
//  2. Explicit media _ids (legacy by-id authoring path). Stamp those docs,
//     still guarded by timestamp overlap.
//  3. No explicit reference. Fall back to timestamp overlap on the device.
//
// Each update is its own write, so the recordings of a batch are tagged in
// parallel; two updates never target the same document unless an overlap
// fallback happens to cover a keyed recording, and Mongo serialises those.
func (b *denormBatch) flushMedia(run func(string, func(context.Context) error), mediaCol *mongo.Collection, mediaIds []string) {
	for _, m := range b.media {
		update, ok := m.update()
		if !ok {
			continue
		}
		filter := m.filter
		run("update media by key with marker data", func(ctx context.Context) error {
			_, err := mediaCol.UpdateMany(ctx, filter, update)
			return err
		})
	}

	for _, marker := range b.overlap {
		update, ok := singleMediaUpdate(marker)
		switch {
		case len(mediaIds) > 0:
			for _, mediaId := range mediaIds {
				if mediaId == "" {
					continue
				}
				mediaObjectId, err := primitive.ObjectIDFromHex(mediaId)
				if err != nil {
					run("parse mediaId", func(context.Context) error {
						return fmt.Errorf("invalid mediaId format: %w", err)
					})
					continue
				}
				if !ok {
					continue
				}
				filter := mediaIdFilter(marker, mediaObjectId)
				run("update media with marker data", func(ctx context.Context) error {
					_, err := mediaCol.UpdateOne(ctx, filter, update)
					return err
				})
			}
		default:
			// No explicit reference: media that overlap with the marker in time
			// may still exist. Update those (device + timestamp overlap) so the
			// frontend can list the names without a join.
			if !ok {
				continue
			}
			filter := mediaOverlapFilter(marker)
			run("update overlapping media with marker data", func(ctx context.Context) error {
				_, err := mediaCol.UpdateMany(ctx, filter, update)
				return err
			})
		}
	}
}

// singleMediaUpdate is the per-marker media update used by the fallback paths
// that cannot be merged across markers.
func singleMediaUpdate(marker models.Marker) (bson.M, bool) {
	m := &mediaUpdate{seen: map[string]struct{}{}}
	markerNames, tagNames, eventNames, categoryNames := markerDenormNames(marker)
	m.addNames(&m.markerNames, "marker", markerNames)
	m.addNames(&m.tagNames, "tag", tagNames)
	m.addNames(&m.eventNames, "event", eventNames)
	m.addNames(&m.categoryNames, "category", categoryNames)
	if summary, ok := markerSummaryEntry(marker); ok {
		m.summaries = append(m.summaries, summary)
	}
	return m.update()
}
