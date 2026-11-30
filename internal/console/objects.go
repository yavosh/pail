package console

import (
	"cmp"
	"context"
	"fmt"
	"strings"
)

func (h *handler) objects(ctx context.Context, loc location) (page, error) {
	switch loc.View {
	case "":
		buckets, err := h.opts.Objects.ListBuckets(ctx)
		p := page{Title: "Buckets", Columns: []string{"Name", "Created"}, Empty: "No buckets yet."}
		for _, bucket := range buckets {
			p.Rows = append(p.Rows, link(location{View: "bucket", Name: bucket.Name}, bucket.Name, date(bucket.Created)))
		}
		return p, err
	case "bucket":
		return h.bucket(ctx, loc)
	case "object":
		o, err := h.opts.Objects.HeadObjectVersion(ctx, loc.Parent, loc.Name, "")
		p := page{Title: o.Key, Facts: []fact{{"Bucket", loc.Parent}, {"Size", fileSize(o.Size)},
			{"Last modified", date(o.LastModified)}, {"ETag", o.ETag}, {"Version ID", o.VersionID}}}
		p.Facts = append(p.Facts, mapFacts(o.Metadata)...)
		return p, err
	default:
		return page{}, errLocation
	}
}

func (h *handler) bucket(ctx context.Context, loc location) (page, error) {
	objects, err := h.opts.Objects.ListObjects(ctx, loc.Name, loc.Prefix, loc.Cursor)
	if err != nil {
		return page{}, err
	}
	p := page{Title: cmp.Or(loc.Prefix, loc.Name), Columns: []string{"Name", "Type", "Size", "Last modified"}, Empty: "No objects here."}
	lastKey, lastFolder := "", ""
	for _, object := range objects {
		name := strings.TrimPrefix(object.Key, loc.Prefix)
		item := location{View: "object", Name: object.Key, Parent: loc.Name, Prefix: loc.Prefix}
		cells := []string{cmp.Or(name, object.Key), "Object", fileSize(object.Size), date(object.LastModified)}
		if part, _, hasSlash := strings.Cut(name, "/"); hasSlash {
			folder := loc.Prefix + part + "/"
			if folder == lastFolder {
				lastKey = object.Key
				continue
			}
			lastFolder = folder
			item = location{View: "bucket", Name: loc.Name, Prefix: folder}
			cells = []string{part + "/", "Folder", "", ""}
		}
		if len(p.Rows) == pageSize {
			p.Next = lastKey
			break
		}
		p.Rows = append(p.Rows, link(item, cells...))
		lastKey = object.Key
	}
	return p, nil
}

func fileSize(n int64) string {
	if n < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	size := float64(n) / 1024
	for _, unit := range []string{"KiB", "MiB", "GiB", "TiB"} {
		if size < 1024 || unit == "TiB" {
			return fmt.Sprintf("%.1f %s", size, unit)
		}
		size /= 1024
	}
	return ""
}
