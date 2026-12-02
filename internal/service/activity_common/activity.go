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

package activity_common

import (
	"context"
	"time"

	"github.com/apache/answer/internal/base/data"
	"github.com/apache/answer/internal/entity"
	"github.com/apache/answer/internal/schema"
	"github.com/apache/answer/internal/service/activityqueue"
	"github.com/apache/answer/internal/service/config"
	"github.com/apache/answer/internal/service/rank"
	"github.com/apache/answer/pkg/converter"
	"github.com/apache/answer/pkg/uid"
	"github.com/segmentfault/pacman/log"
	"xorm.io/xorm"
)

type ActivityRepo interface {
	GetActivityTypeByObjID(ctx context.Context, objectId string, action string) (activityType, rank int, hasRank int, err error)
	GetActivityTypeByObjectType(ctx context.Context, objectKey, action string) (activityType int, err error)
	GetActivity(ctx context.Context, session *xorm.Session, objectID, userID string, activityType int) (
		existsActivity *entity.Activity, exist bool, err error)
	GetUserActivitiesByActivityType(ctx context.Context, userID string, activityType int) (activityList []*entity.Activity, err error)
	GetUserIDObjectIDActivitySum(ctx context.Context, userID, objectID string) (int, error)
	GetActivityTypeByConfigKey(ctx context.Context, configKey string) (activityType int, err error)
	AddActivity(ctx context.Context, activity *entity.Activity) (err error)
	AddActivityWithSession(ctx context.Context, session *xorm.Session, activity *entity.Activity) (err error)
	GetUsersWhoHasGainedTheMostReputation(
		ctx context.Context, startTime, endTime time.Time, limit int) (rankStat []*entity.ActivityUserRankStat, err error)
	GetUsersWhoHasVoteMost(
		ctx context.Context, startTime, endTime time.Time, limit int) (voteStat []*entity.ActivityUserVoteStat, err error)
}

type ActivityCommon struct {
	activityRepo             ActivityRepo
	activityQueueService     activityqueue.Service
	configService            *config.ConfigService
	userRankRepo             rank.UserRankRepo
	data                     *data.Data
}

// NewActivityCommon new activity common
func NewActivityCommon(
	activityRepo ActivityRepo,
	activityQueueService activityqueue.Service,
	configService *config.ConfigService,
	userRankRepo rank.UserRankRepo,
	data *data.Data,
) *ActivityCommon {
	activity := &ActivityCommon{
		activityRepo:         activityRepo,
		activityQueueService: activityQueueService,
		configService:        configService,
		userRankRepo:         userRankRepo,
		data:                 data,
	}
	activity.activityQueueService.RegisterHandler(activity.HandleActivity)
	return activity
}

// HandleActivity handle activity message
// It creates the activity record and, when the configured rank delta is non-zero,
// atomically updates the user's rank score within a single transaction so that
// every reader (permission check, profile page, answer page) shares the same snapshot.
func (ac *ActivityCommon) HandleActivity(ctx context.Context, msg *schema.ActivityMsg) error {
	activityType, rankDelta, hasRank, err := ac.getActivityTypeAndRank(ctx, string(msg.ActivityTypeKey))
	if err != nil {
		log.Errorf("error getting activity type %s, activity type is %d", err, activityType)
		return err
	}

	act := &entity.Activity{
		UserID:           msg.UserID,
		TriggerUserID:    msg.TriggerUserID,
		ObjectID:         uid.DeShortID(msg.ObjectID),
		OriginalObjectID: uid.DeShortID(msg.OriginalObjectID),
		ActivityType:     activityType,
		Cancelled:        entity.ActivityAvailable,
		Rank:             rankDelta,
		HasRank:          hasRank,
	}
	if len(msg.RevisionID) > 0 {
		act.RevisionID = converter.StringToInt64(msg.RevisionID)
	}

	if rankDelta == 0 {
		if err := ac.activityRepo.AddActivity(ctx, act); err != nil {
			return err
		}
		return nil
	}

	_, txErr := ac.data.DB.Transaction(func(session *xorm.Session) (result any, err error) {
		session = session.Context(ctx)

		user := &entity.User{}
		exist, err := session.ID(msg.UserID).ForUpdate().Get(user)
		if err != nil {
			log.Errorf("get user %s error: %v", msg.UserID, err)
			return nil, err
		}
		if !exist {
			log.Warnf("user %s not found, skip rank update", msg.UserID)
			return nil, nil
		}

		err = ac.userRankRepo.ChangeUserRank(ctx, session, msg.UserID, user.Rank, rankDelta)
		if err != nil {
			log.Errorf("change user %s rank error: %v", msg.UserID, err)
			return nil, err
		}

		if err = ac.activityRepo.AddActivityWithSession(ctx, session, act); err != nil {
			return nil, err
		}
		return nil, nil
	})
	if txErr != nil {
		log.Errorf("handle activity transaction error: %v", txErr)
		return txErr
	}
	return nil
}

func (ac *ActivityCommon) getActivityTypeAndRank(ctx context.Context, configKey string) (
	activityType, rank int, hasRank int, err error) {
	cfg, err := ac.configService.GetConfigByKey(ctx, configKey)
	if err != nil {
		return 0, 0, 0, err
	}
	activityType = cfg.ID
	rank = cfg.GetIntValue()
	if rank != 0 {
		hasRank = 1
	}
	return
}
