use super::*;

#[derive(Clone, Copy)]
pub(super) enum CourseList {
    Newest,
    Ranked(u32),
    Random,
    ScoreRange(u32, i64, i64),
    ClearRate(i64, i64),
}

pub(super) fn course_page_size(size: u32) -> u32 {
    match size {
        0 => 100,
        size => size.min(100),
    }
}

pub(super) fn recommended_courses(extra_data: &[String]) -> CourseList {
    let Some(max_fail) = extra_data
        .get(2)
        .filter(|_| extra_data.first().is_some_and(|value| value == "1"))
        .and_then(|value| value.parse::<i32>().ok())
    else {
        return CourseList::Random;
    };

    match max_fail {
        ..=34 => CourseList::ClearRate(50, 100),
        35..=74 => CourseList::ClearRate(20, 49),
        75..=95 => CourseList::ClearRate(5, 19),
        _ => CourseList::ClearRate(0, 4),
    }
}

pub(super) fn filter_course_meta(meta: &mut GetMetaInfo, options: u8) {
    if options & 1 == 0 {
        meta.tags.clear();
    }
    if options & 2 == 0 {
        meta.ratings.clear();
    }
    if options & 4 == 0 {
        meta.meta_binary.0.clear();
    }
}

impl DatastoreUser {
    pub(super) async fn smm_course_list(
        &self,
        list: CourseList,
        offset: u32,
        limit: u32,
    ) -> Result<Vec<DataStoreCustomRankingResult>, ErrorCode> {
        let app = match list {
            CourseList::Ranked(app) | CourseList::ScoreRange(app, _, _) => i64::from(app),
            _ => 0,
        };
        let makers = (400_000_000..500_000_000).contains(&app);
        let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "SELECT object.data_id, COALESCE(ranking.value, 0)::bigint
             FROM datastore.objects object ",
        );
        let optional_ranking = matches!(list, CourseList::Newest | CourseList::ClearRate(..));
        query.push(if optional_ranking {
            "LEFT JOIN "
        } else {
            "JOIN "
        });
        query.push(
            "datastore.object_custom_rankings ranking ON ranking.data_id = object.data_id
             AND ranking.application_id = ",
        );
        query.push_bind(app);

        if matches!(list, CourseList::ClearRate(..)) {
            query.push(
                " JOIN datastore.object_ratings clears
                    ON clears.data_id = object.data_id AND clears.slot = 2
                  JOIN datastore.object_ratings attempts
                    ON attempts.data_id = object.data_id AND attempts.slot = 3",
            );
        }
        query.push(
            " WHERE object.upload_completed = TRUE AND object.deleted = FALSE
              AND object.under_review = FALSE AND ",
        );
        query.push(if makers {
            "object.data_type = 1"
        } else {
            "object.data_type BETWEEN 3 AND 49"
        });
        match list {
            CourseList::ScoreRange(_, min, max) => {
                query.push(" AND ranking.value BETWEEN ").push_bind(min);
                query.push(" AND ").push_bind(max);
            }
            CourseList::ClearRate(min, max) => {
                query
                    .push(
                        " AND ROUND((clears.total_value + 0.6) * 100 /
                                  NULLIF(attempts.total_value + 3, 0)) BETWEEN ",
                    )
                    .push_bind(min);
                query.push(" AND ").push_bind(max);
            }
            _ => {}
        }
        query.push(match list {
            CourseList::Newest => " ORDER BY object.creation_date DESC, object.data_id DESC",
            CourseList::Ranked(_) => " ORDER BY ranking.value DESC, object.data_id DESC",
            _ => " ORDER BY RANDOM()",
        });
        query.push(" LIMIT ").push_bind(i64::from(limit.min(100)));
        query.push(" OFFSET ").push_bind(i64::from(offset));

        let rows = query
            .build_query_as::<(i64, i64)>()
            .fetch_all(&self.dm.db_pool)
            .await
            .map_err(|error| {
                error!("course list query failed: {error}");
                ErrorCode::DataStore_Unknown
            })?;
        let ranked = matches!(
            list,
            CourseList::Ranked(_) | CourseList::Newest | CourseList::ScoreRange(..)
        );
        let mut results = Vec::with_capacity(rows.len());
        for (dataid, score) in rows {
            if let Ok(meta_info) = self.get_object_info_by_data_id(dataid, 0).await {
                if self
                    .verify_object_permission(meta_info.owner, &meta_info.permission)
                    .is_ok()
                {
                    let order = if ranked {
                        offset
                            .saturating_add(results.len() as u32)
                            .saturating_add(1)
                    } else {
                        0
                    };
                    results.push(DataStoreCustomRankingResult {
                        order,
                        score: score as u32,
                        meta_info,
                    });
                }
            }
        }
        Ok(results)
    }

    pub(super) async fn smm_custom_ranking(
        &self,
        param: DataStoreGetCustomRankingParam,
    ) -> Result<(Vec<DataStoreCustomRankingResult>, Vec<QResult>), ErrorCode> {
        let app = param.application_id;
        let offset = param.result_range.offset;
        let limit = course_page_size(param.result_range.size);
        let mut results = self
            .smm_course_list(CourseList::Ranked(app), offset, limit)
            .await?;
        if results.is_empty() && app >= 100_000_000 {
            let kind_start = i64::from(app / 100_000_000 * 100_000_000);
            let previous = sqlx::query_scalar::<_, Option<i64>>(
                "SELECT MAX(application_id)::bigint FROM datastore.object_custom_rankings
                 WHERE application_id < $1 AND application_id >= $2",
            )
            .bind(i64::from(app))
            .bind(kind_start)
            .fetch_one(&self.dm.db_pool)
            .await
            .map_err(|error| {
                error!("query failed: {error}");
                ErrorCode::DataStore_Unknown
            })?;
            if let Some(previous) = previous {
                results = self
                    .smm_course_list(CourseList::Ranked(previous as u32), offset, limit)
                    .await?;
            }
        }
        for result in &mut results {
            filter_course_meta(&mut result.meta_info, param.result_option);
        }
        let statuses = vec![QResult::success(ErrorCode::Core_Unknown); results.len()];
        Ok((results, statuses))
    }

    pub(super) async fn smm_rate_object(
        &self,
        data_id: i64,
        slot: i8,
        value: i32,
    ) -> Result<RatingInfo, ErrorCode> {
        let (total_value, count, initial_value) = sqlx::query_as::<_, (i64, i32, i64)>(
            "INSERT INTO datastore.object_ratings
                (data_id, slot, flag, internal_flag, lock_type, initial_value, range_min,
                 range_max, period_hour, period_duration, total_value, count)
             VALUES ($1, $2, 0, 0, 0, 0, 0, 2147483647, 0, 0, $3, 1)
             ON CONFLICT (data_id, slot) DO UPDATE
             SET total_value = COALESCE(datastore.object_ratings.total_value, 0) + EXCLUDED.total_value,
                 count = datastore.object_ratings.count + 1
             RETURNING total_value::bigint, count::integer, COALESCE(initial_value, 0)::bigint",
        )
        .bind(data_id)
        .bind(i16::from(slot))
        .bind(i64::from(value))
        .fetch_one(&self.dm.db_pool)
        .await
        .map_err(|error| {
            error!("rating update failed: {error}");
            ErrorCode::DataStore_Unknown
        })?;

        Ok(RatingInfo {
            total_value,
            count: count as u32,
            initial_value,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) enum UploadKind {
    Course,
    Attachment,
}

static OBJECT_HTTP: std::sync::LazyLock<Result<reqwest::Client, reqwest::Error>> =
    std::sync::LazyLock::new(|| {
        reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
    });

impl DatastoreUser {
    pub(super) async fn smm_complete_upload(
        &self,
        param: CompletePostParam,
        kind: UploadKind,
    ) -> Result<String, ErrorCode> {
        if !param.success && matches!(kind, UploadKind::Attachment) {
            return Err(ErrorCode::DataStore_InvalidArgument);
        }
        let (owner, size, under_review) = sqlx::query_as::<_, (Option<i64>, Option<i64>, bool)>(
            "SELECT owner::bigint, size::bigint, under_review FROM datastore.objects
             WHERE data_id = $1 AND deleted = FALSE",
        )
        .bind(param.dataid)
        .fetch_optional(&self.dm.db_pool)
        .await
        .map_err(|error| {
            error!("upload lookup failed: {error}");
            ErrorCode::DataStore_Unknown
        })?
        .ok_or(ErrorCode::DataStore_NotFound)?;

        if owner != Some(i64::from(self.base.pid)) {
            return Err(ErrorCode::DataStore_PermissionDenied);
        }
        if under_review {
            return Err(ErrorCode::DataStore_UnderReviewing);
        }

        if !param.success {
            sqlx::query("UPDATE datastore.objects SET deleted = TRUE WHERE data_id = $1 AND upload_completed = FALSE")
                .bind(param.dataid)
                .execute(&self.dm.db_pool)
                .await
                .map_err(|error| {
                    error!("discarding failed upload failed: {error}");
                    ErrorCode::DataStore_Unknown
                })?;
            return Ok(String::new());
        }

        let Some(size) = size.and_then(|size| u64::try_from(size).ok()) else {
            return Err(ErrorCode::DataStore_InvalidArgument);
        };
        let extension = match kind {
            UploadKind::Course => "bin",
            UploadKind::Attachment => "jpg",
        };
        let key = format!("data/{}.{extension}", param.dataid);
        let url = self.dm.s3_presigner.generate_presigned_get(&key);
        verify_upload_size(&url, size).await?;
        let updated = sqlx::query(
            "UPDATE datastore.objects SET upload_completed = TRUE
             WHERE data_id = $1 AND deleted = FALSE AND under_review = FALSE
               AND owner::bigint = $2 AND size::bigint = $3",
        )
        .bind(param.dataid)
        .bind(owner)
        .bind(size as i64)
        .execute(&self.dm.db_pool)
        .await
        .map_err(|error| {
            error!("couldnt finalize SMM upload: {error}");
            ErrorCode::DataStore_Unknown
        })?;
        if updated.rows_affected() != 1 {
            return Err(ErrorCode::DataStore_NotFound);
        }
        Ok(url)
    }
}

async fn verify_upload_size(url: &str, expected: u64) -> Result<(), ErrorCode> {
    let client = OBJECT_HTTP
        .as_ref()
        .map_err(|_| ErrorCode::DataStore_Unknown)?;
    let mut request = client.get(url);
    if expected > 0 {
        request = request.header(reqwest::header::RANGE, "bytes=0-0");
    }
    let response = request.send().await.map_err(|_| {
        warn!("request failed during validation");
        ErrorCode::DataStore_Unknown
    })?;
    let actual = match response.status() {
        reqwest::StatusCode::PARTIAL_CONTENT => response
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("bytes 0-0/"))
            .and_then(|size| size.parse().ok()),
        reqwest::StatusCode::OK => response.content_length(),
        reqwest::StatusCode::NOT_FOUND => return Err(ErrorCode::DataStore_NotFound),
        status => {
            warn!(%status, "obj storage rejected upload verification");
            return Err(ErrorCode::DataStore_Unknown);
        }
    };
    if actual != Some(expected) {
        return Err(ErrorCode::DataStore_Unknown);
    }
    Ok(())
}