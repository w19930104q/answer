/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package follow

import (
	"context"
	"strconv"

	"github.com/apache/answer/internal/entity"
	"github.com/apache/answer/internal/schema"
	"github.com/apache/answer/internal/service/activity_common"
	tagcommon "github.com/apache/answer/internal/service/tag_common"
)

type FollowRepo interface {
	Follow(ctx context.Context, objectId, userId string) error
	FollowCancel(ctx context.Context, objectId, userId string) error
}

type FollowService struct {
	tagRepo          tagcommon.TagCommonRepo
	followRepo       FollowRepo
	followCommonRepo activity_common.FollowRepo
}

func NewFollowService(
	followRepo FollowRepo,
	followCommonRepo activity_common.FollowRepo,
	tagRepo tagcommon.TagCommonRepo,
) *FollowService {
	return &FollowService{
		followRepo:       followRepo,
		followCommonRepo: followCommonRepo,
		tagRepo:          tagRepo,
	}
}

// Follow or cancel follow object
func (fs *FollowService) Follow(ctx context.Context, dto *schema.FollowDTO) (resp schema.FollowResp, err error) {
	objectID := dto.ObjectID

	// For tags, resolve synonyms to their main tag so that follow/unfollow
	// always operates on the canonical tag identity.
	tagInfo, tagExist, tagErr := fs.tagRepo.GetTagByID(ctx, objectID, false)
	if tagErr == nil && tagExist && tagInfo.MainTagID > 0 {
		mainTagID := strconv.FormatInt(tagInfo.MainTagID, 10)
		mainTag, mainExist, mainErr := fs.tagRepo.GetTagByID(ctx, mainTagID, false)
		if mainErr == nil && mainExist {
			if dto.IsCancel {
				// When cancelling on a synonym, cancel both the synonym
				// follow and the main tag follow to fully clean up.
				_ = fs.followRepo.FollowCancel(ctx, objectID, dto.UserID)
			}
			objectID = mainTag.ID
		}
	}

	if dto.IsCancel {
		err = fs.followRepo.FollowCancel(ctx, objectID, dto.UserID)
	} else {
		err = fs.followRepo.Follow(ctx, objectID, dto.UserID)
	}
	if err != nil {
		return resp, err
	}
	follows, err := fs.followCommonRepo.GetFollowAmount(ctx, objectID)
	if err != nil {
		return resp, err
	}

	resp.Follows = follows
	resp.IsFollowed = !dto.IsCancel
	return resp, nil
}

// UpdateFollowTags update user follow tags
func (fs *FollowService) UpdateFollowTags(ctx context.Context, req *schema.UpdateFollowTagsReq) (err error) {
	objIDs, err := fs.followCommonRepo.GetFollowIDs(ctx, req.UserID, entity.Tag{}.TableName())
	if err != nil {
		return
	}
	oldFollowTagList, err := fs.tagRepo.GetTagListByIDs(ctx, objIDs)
	if err != nil {
		return err
	}

	// Resolve followed tags to their effective (main) tag slug names.
	// If a user follows a synonym, treat it as following the main tag.
	oldEffectiveSlugSet := make(map[string]bool)
	for _, tag := range oldFollowTagList {
		effectiveSlug := tag.SlugName
		if tag.MainTagID > 0 && tag.MainTagSlugName != "" {
			effectiveSlug = tag.MainTagSlugName
		}
		oldEffectiveSlugSet[effectiveSlug] = true
	}

	newTagSlugSet := make(map[string]bool)
	for _, slug := range req.SlugNameList {
		newTagSlugSet[slug] = true
	}

	// Cancel old follows whose effective slug is not in the new list
	for _, tag := range oldFollowTagList {
		effectiveSlug := tag.SlugName
		if tag.MainTagID > 0 && tag.MainTagSlugName != "" {
			effectiveSlug = tag.MainTagSlugName
		}
		if !newTagSlugSet[effectiveSlug] {
			err := fs.followRepo.FollowCancel(ctx, tag.ID, req.UserID)
			if err != nil {
				return err
			}
		}
	}

	// Add new follows, resolving synonyms to the main tag
	for _, tagSlugName := range req.SlugNameList {
		if oldEffectiveSlugSet[tagSlugName] {
			continue
		}
		tagInfo, exist, err := fs.tagRepo.GetTagBySlugName(ctx, tagSlugName)
		if err != nil {
			return err
		}
		if !exist {
			continue
		}
		// If the tag is a synonym, follow the main tag instead
		followTagID := tagInfo.ID
		if tagInfo.MainTagID > 0 && tagInfo.MainTagSlugName != "" {
			mainTagInfo, mainTagExist, mainTagErr := fs.tagRepo.GetTagBySlugName(ctx, tagInfo.MainTagSlugName)
			if mainTagErr == nil && mainTagExist {
				followTagID = mainTagInfo.ID
			}
		}
		err = fs.followRepo.Follow(ctx, followTagID, req.UserID)
		if err != nil {
			return err
		}
	}

	return nil
}
