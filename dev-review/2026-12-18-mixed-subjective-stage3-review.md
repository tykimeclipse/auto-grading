# 3단계 리뷰: 성취도 이력 분모

- 작성일: 2026-12-18
- 대상 변경: [course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql](../db/course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql)의 `_student_achievement_history_core`
- 함께 확인: [2단계 실행 검증](2026-12-18-mixed-subjective-stage2-verification.md), [마이그레이션 주석의 배포 순서](../db/mixed_subjective_stage1_schema.sql), [최종 개발계획](2026-12-18-mixed-subjective-development-plan.md)
- 결론: **이력 분모 수정은 정확합니다. 2차 리뷰 필수 1(분모 0인 과거 응시, 분모 계산 한 곳으로 모으기)을 그대로 구현했습니다.** 배포 전에 할 일은 감사 SQL 1개 갱신과 기존 이력의 전후 비교입니다(아래 필수).
- 리뷰 범위: 코드 정적 검토입니다.

2단계 리뷰의 필수 두 가지와 실행 검증 9개 항목은 모두 반영·확인되었습니다. 필수 두 가지는 배포 전 진행 중 응시 점검과 혼합 등록을 3단계 배포 뒤에 여는 것이었고, 둘 다 마이그레이션 주석과 계획에 들어갔습니다.

---

## 확인 결과

### 분모 계산

새 `history_inputs` CTE에서 분모를 **한 번만** 계산하고, 이후 문항 수 표시와 1차·2차·최종·교사 점수 재계산이 모두 `hi.total_items`를 참조합니다. 예전에는 같은 `coalesce` 식이 10번 넘게 반복되었습니다.

```
coalesce(
  nullif(la.attempt_total_items, 0),                                    -- 응시 스냅샷(0이면 건너뜀)
  case when ts.source_type <> 'manual' then nullif(tic.objective_count, 0) end,  -- 미응시 자동 시험: 객관식 수
  ts.total_items,                                                       -- 수동 평가·그 밖의 경우
  0
)
```

| 경우 | 분모 | 판정 |
|---|---|---|
| 혼합 시험(10문항 중 주관식 2), 응시함 | 스냅샷 8 | `6/8 · 75%`로 채점·교사 화면과 일치 |
| 혼합 시험, 발행만 하고 미응시 | 객관식 수 8 | 정상(예전 식이면 10) |
| 과거 응시, 스냅샷 0 | 객관식 수(=전체 수) | 2차 리뷰 필수 1 해결 |
| 수동 평가 | 스냅샷(교사 입력 시 전체 수) → `ts.total_items` | 기존과 동일 |
| 기존 객관식 시험, 정상 스냅샷 | 스냅샷 = 문항 수 | 기존과 동일 |

### 기존 산식과의 동등성

예전 산식과 줄 단위로 비교했습니다. **분모의 우선순위 말고는 결과가 바뀌는 부분이 없습니다.**

- **1차·2차 점수**: 저장된 퍼센트를 먼저 쓰고, 없을 때만 `정답 수 / 분모`로 재계산합니다. 이 구조는 그대로입니다.
- **수동 평가의 최종 점수**: `case when teacher_final_score_percent is not null ... else null`을 `round(teacher_final_score_percent, 1)`로 줄였습니다. `round(null)`은 `null`이므로 결과가 같습니다.
- **자동 시험의 최종 점수**: 예전에 있던 "정답 수가 null이 아님" 조건이 빠졌습니다. 정답 수가 null이면 계산 결과도 null이므로 결과가 같습니다.
- **평가일**: `Asia/Seoul` 기준이 유지됩니다. 기존 감사 SQL([audit stage7_part3](../db/audit_course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql))은 함수 본문에서 `at time zone 'Asia/Seoul'` 문자열만 찾으므로, CTE 별칭이 `la.`에서 `hi.`로 바뀌어도 통과합니다.
- **반환 계약**: 반환 컬럼, 정렬, 권한, `security definer`, `stable`이 바뀌지 않았습니다.

### 다른 성취도 경로

- **통계 core와 대단원 성취도**: `attempts.total_items`만 사용하므로 이번 이력 분모와 같은 기준입니다. 이로써 학생 화면의 통계, 이력, 대단원 상세가 모두 같은 분모를 씁니다.
- **`*_by_code` / `*_by_token`**: 과거 조회 함수들은 stage6 part2b에서 core 호출로 전환되어 있어 따로 고칠 필요가 없습니다.

---

## 필수

### 필수 1. 기존 이력의 분모가 바뀌는 행을 배포 전에 확인하세요

분모의 우선순위가 "시험지 문항 수 우선"에서 "응시 스냅샷 우선"으로 바뀌었습니다. 기존 객관식 시험에서는 두 값이 같으므로 결과가 같아야 합니다. 다만 과거에 스냅샷과 문항 수가 0이 아닌 다른 값으로 어긋난 응시가 있으면, 그 행의 이력 문항 수가 바뀝니다. 계획 4단계의 "이력 문항 수와 점수를 배포 전후에 비교"를 구체적으로 실행할 수 있도록 쿼리를 드립니다.

1단계 마이그레이션 적용 후, 이력 함수 교체 **전에** 실행하세요. 혼합 시험지를 등록하기 전이라면 **0건**이어야 합니다.

```sql
with latest as (
  select distinct on (a.assignment_id)
         a.assignment_id, a.total_items
  from auto_grading.attempts a
  where a.assignment_id is not null
  order by a.assignment_id,
           coalesce(a.completed_at, a.round2_submitted_at, a.round1_submitted_at,
                    a.updated_at, a.started_at) desc
),
counts as (
  select test_set_id,
         count(*) as all_count,
         count(*) filter (where item_type = 'objective') as objective_count
  from auto_grading.test_items
  group by test_set_id
),
compared as (
  select asg.id as assignment_id, ts.title, ts.source_type,
         l.total_items as attempt_total, c.all_count, c.objective_count,
         ts.total_items as test_set_total,
         coalesce(nullif(c.all_count, 0), l.total_items, ts.total_items, 0) as old_denominator,
         coalesce(nullif(l.total_items, 0),
                  case when ts.source_type <> 'manual' then nullif(c.objective_count, 0) end,
                  ts.total_items, 0) as new_denominator
  from auto_grading.assignments asg
  join auto_grading.test_sets ts on ts.id = asg.test_set_id
  left join latest l on l.assignment_id = asg.id
  left join counts c on c.test_set_id = asg.test_set_id
)
select *
from compared
where old_denominator is distinct from new_denominator;
```

결과가 0건이 아니면 행마다 원인을 확인하세요. 새 분모는 통계 core·대단원 성취도가 이미 쓰는 값과 같으므로, 대부분은 "이력만 다르게 보이던 것이 바로잡히는" 경우일 것입니다. 이 결과와 판단을 4단계 검증 기록에 남겨 주세요.

### 필수 2. 회귀 감사 SQL의 분모 비교를 객관식 수 기준으로 바꾸세요

계획 4단계에는 "기존 SQL 검증에서 자동 응시 분모와 시험지 전체 수를 직접 비교하는 항목은 객관식 문항 수와 비교하도록 갱신한다"고 되어 있습니다. 하지만 아직 반영되지 않았습니다.

[audit_answer_item_sections_stage8_final_regression.sql:320](../db/audit_answer_item_sections_stage8_final_regression.sql#L320)의 `active_attempt_total_items_mismatch_count`는 진행 중 응시의 `attempts.total_items`를 `test_sets.total_items`와 비교합니다. 이 값은 [433행](../db/audit_answer_item_sections_stage8_final_regression.sql#L433)에서 `active_attempt_integrity_passed`의 **통과 조건**으로 쓰입니다. 따라서 혼합 시험을 응시 중인 학생이 한 명만 있어도, 정상 상태인데 감사가 실패(8 ≠ 10)합니다.

- 비교 대상을 객관식 문항 수로 바꾸세요. 2단계 리뷰의 배포 전 점검 쿼리와 같은 기준입니다. 수동 평가는 문항 행이 없으므로 기존처럼 `test_sets.total_items`와 비교하면 됩니다.
- 같은 파일의 `itemized_total_items_mismatch_count`(`test_sets.total_items` ↔ 전체 문항 수)는 의미가 그대로이므로 바꾸지 않습니다.
- 같은 파일의 트리거·제약 확인 항목(50-90행)은 "목록에 있는 것이 존재하는지"만 보는 방식이라, 1단계에서 추가한 트리거와 제약 때문에 실패하지는 않습니다. 원하면 새 제약 2개(`chk_test_items_item_type`, `chk_test_items_item_type_answer_key`)와 트리거 2개(`trg_test_items_protect_attempt_composition`, `trg_test_items_normalize_answer_key`)를 목록에 추가해 회귀 감시 대상으로 삼을 수 있습니다.

---

## 요청 사항: 3단계 실행 검증 결과 첨부

| 검증 | 기대 결과 |
|---|---|
| 필수 1 쿼리(혼합 등록 전 개발 DB) | 0건, 또는 0건이 아닌 행마다 원인 기록 |
| 혼합 시험 응시 후 학생 성취도 이력 | 문항 수 8, 1차 `6/8 · 75%`, 2차·최종 `8/8 · 100%` |
| 혼합 시험 발행 후 미응시 | 이력 문항 수 8 |
| `total_items = 0`인 과거 응시(개발 DB에서 재현) | 문항 수와 점수가 배포 전과 같음 |
| 수동 평가 이력 | 문항 수·1차·최종 점수가 배포 전과 같고, 2차는 계속 빈칸 |
| 학생 화면의 통계·이력·대단원 상세 | 혼합 시험에서 세 화면의 분모가 모두 8 |
| 기존 감사 SQL(stage7_part3, 수정한 stage8) | blocking 0 |

---

## 다음 단계: 4단계 통합 검수와 배포

1~3단계 코드 리뷰는 이것으로 끝났습니다. 필수 1·2와 위 검증 결과를 첨부한 뒤 4단계로 넘어가세요. 운영 배포 순서는 마이그레이션 주석과 계획에 적힌 순서입니다.

1. 1단계 스키마를 적용합니다.
2. 진행 중 응시 분모 점검(2단계 리뷰 필수 1)과 이력 분모 비교(이 문서 필수 1)를 실행합니다.
3. 2단계 RPC와 학생 화면, 3단계 이력 함수를 적용합니다.
4. 감사 SQL을 실행합니다.
5. 테스트 과제로 혼합 시험지를 끝까지 통과시킵니다.
6. 등록 RPC와 업로드 화면을 열어 혼합 등록을 허용합니다.

실제 발행 전에는 계획대로 통합 검수 결과와 배포 순서를 마지막으로 리뷰하겠습니다.
