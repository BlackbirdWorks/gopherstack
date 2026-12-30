package rds

import (
	"encoding/xml"
	"fmt"
	"net/url"

	svcTags "github.com/blackbirdworks/gopherstack/pkgs/tags"
)

func (h *Handler) handleListTagsForResource(vals url.Values) (any, error) {
	arn := vals.Get("ResourceName")
	tags := h.Backend.ListTagsForResource(arn)

	members := make([]svcTags.KV, 0, len(tags))
	for _, t := range tags {
		members = append(members, svcTags.KV(t))
	}

	return &listTagsForResourceResponse{
		Xmlns:   rdsXMLNS,
		TagList: xmlTagList{Members: members},
	}, nil
}

// applyCreateTags parses the Tags.Tag.N.Key/Value parameters every RDS
// Create* op accepts and, if present, stores them under arn -- the same
// store ListTagsForResource reads. Every Create* op that accepts Tags in the
// real SDK must call this (gopherstack-2mwl: tags accepted but never
// reaching the tag store).
func (h *Handler) applyCreateTags(vals url.Values, arn string) {
	_, entries := svcTags.PinnedIDFromList(
		parseTagEntries(vals),
		func(t Tag) (string, string) { return t.Key, t.Value },
	)
	if len(entries) > 0 {
		h.Backend.AddTagsToResource(arn, entries)
	}
}

func (h *Handler) handleAddTagsToResource(vals url.Values) (any, error) {
	arn := vals.Get("ResourceName")
	tags := parseTagEntries(vals)
	if pinned, _ := svcTags.PinnedIDFromList(
		tags,
		func(t Tag) (string, string) { return t.Key, t.Value },
	); pinned != "" {
		return nil, fmt.Errorf("%w: tag %q is only valid on CreateDBInstance", ErrInvalidParameter, svcTags.PinnedIDKey)
	}

	if err := h.Backend.TagResourceChecked(arn, tags); err != nil {
		return nil, err
	}

	return &addTagsToResourceResponse{Xmlns: rdsXMLNS}, nil
}

func (h *Handler) handleRemoveTagsFromResource(vals url.Values) (any, error) {
	arn := vals.Get("ResourceName")
	keys := parseTagKeyMembers(vals)
	if err := h.Backend.UntagResourceChecked(arn, keys); err != nil {
		return nil, err
	}

	return &removeTagsFromResourceResponse{Xmlns: rdsXMLNS}, nil
}

type listTagsForResourceResponse struct {
	XMLName xml.Name   `xml:"ListTagsForResourceResponse"`
	Xmlns   string     `xml:"xmlns,attr"`
	TagList xmlTagList `xml:"ListTagsForResourceResult>TagList"`
}

type xmlTagList struct {
	Members []svcTags.KV `xml:"Tag"`
}

type addTagsToResourceResponse struct {
	XMLName xml.Name `xml:"AddTagsToResourceResponse"`
	Xmlns   string   `xml:"xmlns,attr"`
}

type removeTagsFromResourceResponse struct {
	XMLName xml.Name `xml:"RemoveTagsFromResourceResponse"`
	Xmlns   string   `xml:"xmlns,attr"`
}

// parseTagEntries parses Tags.Tag.N.Key/Value form values.
func parseTagEntries(vals url.Values) []Tag {
	var tags []Tag
	for i := 1; ; i++ {
		key := vals.Get(fmt.Sprintf("Tags.Tag.%d.Key", i))
		if key == "" {
			return tags
		}
		tags = append(tags, Tag{Key: key, Value: vals.Get(fmt.Sprintf("Tags.Tag.%d.Value", i))})
	}
}

func parseTagKeyMembers(vals url.Values) []string {
	var keys []string
	for i := 1; ; i++ {
		k := vals.Get(fmt.Sprintf("TagKeys.member.%d", i))
		if k == "" {
			return keys
		}
		keys = append(keys, k)
	}
}
