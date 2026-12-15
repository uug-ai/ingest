package markers

import (
	"context"
	"strings"
	"testing"

	"github.com/uug-ai/models/pkg/models"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// trackMarkers is the shape the analysers produce: one marker per tracked
// object on one recording, most of them with the same name and category.
func trackMarkers(organisation primitive.ObjectID, mediaKey string) []models.Marker {
	projectId := models.DefaultProjectId(organisation)
	mk := func(name string, track string, start, end int64) models.Marker {
		return models.Marker{
			Name:           name,
			OrganisationId: organisation.Hex(),
			ProjectId:      &projectId,
			DeviceId:       "dublin",
			StartTimestamp: start,
			EndTimestamp:   end,
			Categories:     []models.MarkerCategory{{Name: "classification"}},
			Detections:     []models.DetectionRef{{RunId: "run-1", TrackId: track}},
			MediaKeys:      []string{mediaKey},
		}
	}
	return []models.Marker{
		mk("pedestrian", "1", 1000, 1014),
		mk("pedestrian", "2", 1000, 1030),
		mk("pedestrian", "3", 1001, 1008),
		mk("cyclist", "61", 1023, 1030),
	}
}

func updateOneModel(t *testing.T, m mongo.WriteModel) *mongo.UpdateOneModel {
	t.Helper()
	up, ok := m.(*mongo.UpdateOneModel)
	if !ok {
		t.Fatalf("write model = %T, want *mongo.UpdateOneModel", m)
	}
	return up
}

// TestDenormBatchDeduplicatesOptions pins the point of batching: twenty
// markers named "pedestrian" cost one option upsert, not twenty, and the
// categories attached to a name are unioned across the markers that carry it.
func TestDenormBatchDeduplicatesOptions(t *testing.T) {
	organisation := primitive.NewObjectID()
	markers := trackMarkers(organisation, "demo/rec.mp4")
	markers[1].Categories = append(markers[1].Categories, models.MarkerCategory{Name: "review"})

	batch := newDenormBatch(1234)
	for _, marker := range markers {
		marker.ProjectId = resolveMarkerProject(marker)
		batch.add(marker)
	}

	options := batch.markerOptions.models(batch.now, true)
	if len(options) != 2 {
		t.Fatalf("marker option upserts = %d, want 2 (pedestrian, cyclist)", len(options))
	}
	first := updateOneModel(t, options[0])
	if got := first.Filter.(bson.M)["value"]; got != "pedestrian" {
		t.Errorf("first option value = %v, want pedestrian (insertion order)", got)
	}
	update := first.Update.(bson.M)
	categories := update["$addToSet"].(bson.M)["categories"].(bson.M)["$each"].([]string)
	if len(categories) != 2 || categories[0] != "classification" || categories[1] != "review" {
		t.Errorf("pedestrian categories = %v, want union [classification review]", categories)
	}
	if up := first.Upsert; up == nil || !*up {
		t.Error("option write must be an upsert")
	}
	if got := update["$setOnInsert"].(bson.M)["createdAt"]; got != int64(1234) {
		t.Errorf("createdAt = %v, want the batch clock", got)
	}

	categoryOptions := batch.categoryOptions.models(batch.now, false)
	if len(categoryOptions) != 2 {
		t.Fatalf("category option upserts = %d, want 2 (classification, review)", len(categoryOptions))
	}
	if _, has := updateOneModel(t, categoryOptions[0]).Update.(bson.M)["$addToSet"]; has {
		t.Error("category vocabulary must stay flat: no $addToSet")
	}
	if len(batch.tagOptions.models(batch.now, false)) != 0 || len(batch.eventOptions.models(batch.now, false)) != 0 {
		t.Error("no tags or events were added, so no tag/event upserts are expected")
	}
}

// TestDenormBatchKeepsOptionsPerTenant: the same value in two organisations
// (or two projects) is two vocabulary entries, never merged.
func TestDenormBatchKeepsOptionsPerTenant(t *testing.T) {
	a := trackMarkers(primitive.NewObjectID(), "a.mp4")[0]
	b := trackMarkers(primitive.NewObjectID(), "b.mp4")[0]
	c := a
	realProject := primitive.NewObjectID()
	c.ProjectId = &realProject

	batch := newDenormBatch(1)
	batch.add(a)
	batch.add(b)
	batch.add(c)
	if got := len(batch.markerOptions.models(1, true)); got != 3 {
		t.Errorf("option upserts across two organisations and two projects = %d, want 3", got)
	}
	if got := len(batch.media); got != 3 {
		t.Errorf("media updates across tenants = %d, want 3", got)
	}
}

// TestDenormBatchKeepsEveryRange: ranges are per occurrence, so unlike options
// they are never collapsed — every marker still gets its own range document.
func TestDenormBatchKeepsEveryRange(t *testing.T) {
	markers := trackMarkers(primitive.NewObjectID(), "demo/rec.mp4")
	markers[0].Tags = []models.MarkerTag{{Name: "review"}}
	markers[0].Events = []models.MarkerEvent{{Name: "motion", StartTimestamp: 1000, EndTimestamp: 1002}}

	batch := newDenormBatch(1)
	for _, marker := range markers {
		batch.add(marker)
	}
	if got := len(batch.markerRanges); got != len(markers) {
		t.Errorf("marker ranges = %d, want one per marker (%d)", got, len(markers))
	}
	if got := len(batch.tagRanges); got != 1 {
		t.Errorf("tag ranges = %d, want 1", got)
	}
	if got := len(batch.eventRanges); got != 1 {
		t.Errorf("event ranges = %d, want 1", got)
	}
	doc := batch.markerRanges[1].(bson.M)
	if doc["value"] != "pedestrian" || doc["start"] != int64(1000) || doc["end"] != int64(1030) {
		t.Errorf("second range = %v, want pedestrian 1000-1030", doc)
	}
}

// TestDenormBatchMergesMediaUpdate: markers on the same recording produce ONE
// media update whose $addToSet carries the deduplicated names and whose $push
// carries every marker's summary entry, in marker order, still capped.
func TestDenormBatchMergesMediaUpdate(t *testing.T) {
	organisation := primitive.NewObjectID()
	markers := trackMarkers(organisation, "demo/rec.mp4")

	batch := newDenormBatch(1)
	for _, marker := range markers {
		batch.add(marker)
	}
	if len(batch.media) != 1 {
		t.Fatalf("media updates = %d, want 1 for one recording", len(batch.media))
	}
	if len(batch.overlap) != 0 {
		t.Fatalf("overlap fallbacks = %d, want 0: every marker named its recording", len(batch.overlap))
	}
	m := batch.media[0]
	if m.filter["videoFile"] != "demo/rec.mp4" || m.filter["deviceKey"] != "dublin" || m.filter["organisationId"] != organisation.Hex() {
		t.Errorf("media filter = %v, want the by-key link filter", m.filter)
	}
	update, ok := m.update()
	if !ok {
		t.Fatal("merged media update is empty")
	}
	addToSet := update["$addToSet"].(bson.M)
	names := addToSet["markerNames"].(bson.M)["$each"].([]string)
	if len(names) != 2 || names[0] != "pedestrian" || names[1] != "cyclist" {
		t.Errorf("markerNames = %v, want [pedestrian cyclist]", names)
	}
	categories := addToSet["categoryNames"].(bson.M)["$each"].([]string)
	if len(categories) != 1 || categories[0] != "classification" {
		t.Errorf("categoryNames = %v, want [classification]", categories)
	}
	push := update["$push"].(bson.M)["markerSummary"].(bson.M)
	summaries := push["$each"].([]bson.M)
	if len(summaries) != len(markers) {
		t.Fatalf("summary entries = %d, want one per marker (%d)", len(summaries), len(markers))
	}
	for i, marker := range markers {
		if summaries[i]["name"] != marker.Name || summaries[i]["startTimestamp"] != marker.StartTimestamp {
			t.Errorf("summary[%d] = %v, want %s@%d (marker order preserved)", i, summaries[i], marker.Name, marker.StartTimestamp)
		}
	}
	if push["$slice"] != -markerSummaryMaxEntries {
		t.Errorf("$slice = %v, want %d", push["$slice"], -markerSummaryMaxEntries)
	}
}

// TestDenormBatchSplitsMediaByRecordingAndFallback: a marker naming two
// recordings lands in both updates; a marker naming none stays a per-marker
// overlap fallback and never pollutes the keyed updates.
func TestDenormBatchSplitsMediaByRecordingAndFallback(t *testing.T) {
	markers := trackMarkers(primitive.NewObjectID(), "a.mp4")
	markers[0].MediaKeys = []string{"a.mp4", "b.mp4"}
	markers[3].MediaKeys = nil

	batch := newDenormBatch(1)
	for _, marker := range markers {
		batch.add(marker)
	}
	if len(batch.media) != 2 {
		t.Fatalf("media updates = %d, want 2 (a.mp4, b.mp4)", len(batch.media))
	}
	if len(batch.media[0].summaries) != 3 || len(batch.media[1].summaries) != 1 {
		t.Errorf("summaries per recording = %d/%d, want 3/1", len(batch.media[0].summaries), len(batch.media[1].summaries))
	}
	if len(batch.overlap) != 1 || batch.overlap[0].Name != "cyclist" {
		t.Errorf("overlap fallbacks = %v, want only the cyclist", batch.overlap)
	}
	update, ok := singleMediaUpdate(batch.overlap[0])
	if !ok || update["$addToSet"].(bson.M)["markerNames"].(bson.M)["$each"].([]string)[0] != "cyclist" {
		t.Errorf("fallback update = %v, want the cyclist's own names", update)
	}
}

// TestDenormBatchSingleMarkerMatchesLegacyShape: addMarker now writes through
// the same accumulator, so a single marker must still render exactly the
// documents the per-marker writer produced before.
func TestDenormBatchSingleMarkerMatchesLegacyShape(t *testing.T) {
	marker := trackMarkers(primitive.NewObjectID(), "demo/rec.mp4")[0]
	marker.Tags = []models.MarkerTag{{Name: "review"}, {Name: ""}}
	marker.Events = []models.MarkerEvent{{Name: "motion", StartTimestamp: 1000, EndTimestamp: 1002}}

	batch := newDenormBatch(99)
	batch.add(marker)

	if got := len(batch.markerOptions.models(99, true)); got != 1 {
		t.Errorf("marker options = %d, want 1", got)
	}
	tagOptions := batch.tagOptions.models(99, false)
	if len(tagOptions) != 1 {
		t.Fatalf("tag options = %d, want 1 (empty names skipped)", len(tagOptions))
	}
	tagUpdate := updateOneModel(t, tagOptions[0]).Update.(bson.M)
	if tagUpdate["$setOnInsert"].(bson.M)["value"] != "review" || tagUpdate["$set"].(bson.M)["updatedAt"] != int64(99) {
		t.Errorf("tag option update = %v", tagUpdate)
	}
	eventRange := batch.eventRanges[0].(bson.M)
	if eventRange["start"] != int64(1000) || eventRange["end"] != int64(1002) || eventRange["updatedAt"] != int64(99) {
		t.Errorf("event range = %v, want the event's own window and updatedAt", eventRange)
	}
	update, _ := batch.media[0].update()
	addToSet := update["$addToSet"].(bson.M)
	if addToSet["tagNames"].(bson.M)["$each"].([]string)[0] != "review" || addToSet["eventNames"].(bson.M)["$each"].([]string)[0] != "motion" {
		t.Errorf("media $addToSet = %v, want tag and event names", addToSet)
	}
	summary := update["$push"].(bson.M)["markerSummary"].(bson.M)["$each"].([]bson.M)[0]
	if summary["tagNames"].([]string)[0] != "review" || summary["eventNames"].([]string)[0] != "motion" {
		t.Errorf("summary = %v, want tag and event names", summary)
	}
}

// TestDenormBatchEmptyMarkerWritesNothing: a marker without a name, tags,
// events or categories has no projections and no media update.
func TestDenormBatchEmptyMarkerWritesNothing(t *testing.T) {
	batch := newDenormBatch(1)
	batch.add(models.Marker{OrganisationId: primitive.NewObjectID().Hex(), MediaKeys: []string{"x.mp4"}})
	if _, ok := batch.media[0].update(); ok {
		t.Error("empty marker must not produce a media update")
	}
	if len(batch.markerOptions.models(1, true))+len(batch.markerRanges) != 0 {
		t.Error("empty marker must not produce option or range writes")
	}
}

// offlineDB is a database handle on a client that is never connected: fine for
// paths that must complete without issuing a command, and a loud failure for
// any path that does.
func offlineDB(t *testing.T) *mongo.Database {
	t.Helper()
	client, err := mongo.NewClient(options.Client().ApplyURI("mongodb://127.0.0.1:1/?connectTimeoutMS=1&serverSelectionTimeoutMS=1"))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client.Database("offline")
}

// TestDenormBatchFlushEmptyIssuesNoCommand: an empty batch (or one whose markers
// carry nothing) completes without touching the database at all.
func TestDenormBatchFlushEmptyIssuesNoCommand(t *testing.T) {
	batch := newDenormBatch(1)
	batch.add(models.Marker{OrganisationId: primitive.NewObjectID().Hex(), MediaKeys: []string{"x.mp4"}})
	if err := batch.flush(context.Background(), offlineDB(t), true, nil); err != nil {
		t.Fatalf("flush of an empty batch = %v, want nil without any command", err)
	}
}

// TestDenormBatchFlushRejectsBadMediaId: the legacy by-id path still refuses a
// malformed id, and does so before issuing a write for it.
func TestDenormBatchFlushRejectsBadMediaId(t *testing.T) {
	marker := trackMarkers(primitive.NewObjectID(), "")[0]
	marker.MediaKeys = nil
	batch := newDenormBatch(1)
	batch.add(marker)
	if len(batch.overlap) != 1 {
		t.Fatalf("overlap fallbacks = %d, want 1", len(batch.overlap))
	}
	// Strip the projections so the only scheduled write is the media one.
	batch.markerOptions, batch.categoryOptions = optionSet{}, optionSet{}
	batch.markerRanges = nil

	err := batch.flush(context.Background(), offlineDB(t), true, []string{"not-an-object-id"})
	if err == nil || !strings.Contains(err.Error(), "invalid mediaId format") {
		t.Fatalf("flush with a malformed mediaId = %v, want an invalid mediaId error", err)
	}
}
