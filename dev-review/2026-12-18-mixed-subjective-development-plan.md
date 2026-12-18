# 객관식·주관식 혼합 시험지 지원 최종 개발계획

작성일 2026-12-18 · [1차 리뷰](2026-12-18-mixed-subjective-plan-review.md) · [2차 리뷰](2026-12-18-mixed-subjective-plan-review-2.md) · [1단계 구현 리뷰](2026-12-18-mixed-subjective-stage1-review.md) · [1단계 실행 검증](2026-12-18-mixed-subjective-stage1-verification.md) · [2단계 구현 리뷰](2026-12-18-mixed-subjective-stage2-review.md) · [2단계 실행 검증](2026-12-18-mixed-subjective-stage2-verification.md) · [3단계 구현 리뷰](2026-12-18-mixed-subjective-stage3-review.md) · [3·4단계 실행 검증](2026-12-18-mixed-subjective-stage4-verification.md)

## 목표와 기준

시험지에 주관식이 섞여 있어도 섹션, 문항 번호, 순서를 그대로 보여준다. 주관식 줄에는 `주관식 · 문제지에 작성`을 표시한다. 답안 선택과 재풀이는 객관식 문항으로 진행한다. 결과 문구는 기존 형식을 사용한다. 전체 10문항 중 주관식 2문항, 객관식 정답 6개면 `6/8 · 75%`다.

| 구분 | 저장 및 계산 기준 |
| --- | --- |
| `test_sets.total_items` | 시험지 전체 문항 수. 예시에서는 10. 수동 평가도 이 값을 사용한다. |
| `attempts.total_items` | 자동 시험에서는 응시 시작 시 저장한 객관식 문항 수. 예시에서는 8. 수동 평가에서는 교사가 등록한 전체 문항 수다. |
| `test_items.item_type` | `objective` 또는 `subjective`. 기본값은 `objective`이며 기존 문항 행에도 적용한다. |

## 1단계. 스키마와 CSV 등록

- `test_items.item_type`을 추가하고 `NOT NULL`과 허용값을 DB에서 검증한다. 첫 응시가 생긴 시험지의 문항 추가·삭제·유형 변경을 DB에서 차단한다. 첫 응시 생성과 문항 변경이 동시에 일어나도 같은 시험지 단위로 직렬화해 분모가 어긋나지 않게 한다. 문항 구성을 수정해야 하면 새 시험지로 등록한다.
- CSV `answer_key`의 앞뒤 공백을 제거한 뒤 `s` 또는 `S` 한 글자를 주관식 표시로 인정한다. 업로드 화면과 `create_test_set_from_json`에 같은 규칙을 적용한다. `ss`, `s1`, 빈칸 등 유효하지 않은 답안은 CSV 행 번호와 함께 안내한다. `ㄴ` 입력에는 한/영 전환 안내를 추가한다. 기존 객관식 정답 및 복수정답 형식의 호환성을 확인한다.
- 등록 RPC에서 문항 유형을 결정한다. `test_items` 정규화 트리거는 주관식 유형의 원본 값이 `lower(btrim(answer_key_raw)) = 's'`인지 확인하고, 유효하면 정규화 값에 소문자 `s`를 저장한다. 유형과 맞지 않는 원본 값은 거부하고, 객관식의 유효한 답안은 기존 숫자 정규화 경로로 처리한다.
- `CHECK ((item_type = 'subjective') = (answer_key_normalized = 's'))`와 기존 정규화 값의 비어 있지 않음 제약을 적용한다. `subjective`에 숫자 정답을 넣거나 `objective`에 `s` 또는 `S`를 넣는 직접 DB 쓰기도 거부되는지 검증한다.
- 업로드 미리보기에 전체·객관식·주관식 문항 수와 주관식 번호를 표시한다. 객관식이 0문항인 CSV는 화면과 서버에서 등록을 차단한다.

관련 파일 · [스키마와 정규화 트리거](../db/schema.sql#L409) · [등록 RPC](../db/create_test_set_from_json.sql) · [CSV 업로드](../frontend/testset-upload-v3.html)

## 2단계. 응시 시작, 1·2차 채점과 학생 화면

- `start_attempt`에서 객관식 문항 수를 계산해 새 응시의 `attempts.total_items`에 저장한다. 객관식이 0개면 새 응시를 만들기 전에 오류를 반환한다. 재접속 때는 저장된 분모를 사용하고 화면에 보낼 문항 메타데이터에 `item_type`을 포함한다.
- `submit_round1`과 `submit_round2`는 모두 `v_attempt.total_items`를 점수 분모로 사용한다. 현재 객관식 수와 일치하지 않으면 `ATTEMPT_OBJECTIVE_COUNT_MISMATCH`를 반환하고 학생 화면에는 `선생님께 문의해 주세요`라고 안내한다. 시험지 전체 수 정합성은 별도로 검사한다. 1차 제출은 객관식 전체, 2차 제출은 1차에서 틀린 객관식 집합을 요구한다. 두 RPC 모두 주관식 내부 `item_no`가 들어오면 응답을 기록하기 전에 거부한다.
- 1차 오답 목록의 `LEFT JOIN` 집계 대상을 객관식으로 제한한다. 2차 재개는 기존의 1차 오답 `responses` 조회를 사용하며, 재접속해도 같은 객관식 오답만 반환되는지 검증한다.
- 1차 렌더링에는 주관식 행을 포함하고, 답안 선택·미입력 검사·임시 답안 복원·제출에는 객관식 입력 대상을 사용한다. 섹션 안의 표시 번호는 `display_item_no`, 제출과 재풀이에는 내부 `item_no`를 사용한다. 2차 화면에는 재풀이 대상만 표시한다.

관련 파일 · [응시 시작](../db/start_attempt_v2.sql) · [1차 제출](../db/submit_round1_v2.sql) · [2차 제출](../db/submit_round2_v2.sql) · [학생 답안 화면](../frontend/student-answer-omr-v4.html)

## 3단계. 성취도 이력과 교사 기능 검수

- `stage7_part3`의 `_student_achievement_history_core`에서 이력의 분모를 CTE 컬럼 하나로 계산한다. 자동 시험은 `COALESCE(NULLIF(la.attempt_total_items, 0), NULLIF(tic.objective_count, 0), ts.total_items)` 순서로 적용한다. 수동 평가는 `COALESCE(NULLIF(la.attempt_total_items, 0), ts.total_items)`로 계산한다. 화면에 반환하는 문항 수와 점수 재계산에 같은 값을 사용하며, 분모가 양수인 경우에만 정답률을 재계산한다.
- 이력 SQL을 배포할 때 `stage7_part3`의 `Asia/Seoul` 날짜 계산을 유지한다. 배포 전에 같은 이름의 RPC가 여러 SQL 파일에 정의된 경우 실제 적용본을 확인하고, 최신 정의를 바탕으로 배포 SQL을 준비한다.
- 응시 요약 재계산, 교사 목록의 응시 후 점수와 만점 판정, 교사 최종점수 입력 상한, 성취도 통계·대단원 집계는 저장된 응시 분모로 검수한다. 교사 오답 목록과 오답노트 연동은 응답 행을 사용하므로 회귀 검증 대상으로 둔다. 별도 수동 평가의 발행 및 점수 저장·수정도 검증한다.

관련 파일 · [성취도 이력 최신 정의](../db/course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql) · [응시 요약](../db/refresh_attempt_summary.sql) · [교사 최종점수](../db/teacher_score_and_state_rpcs.sql) · [교사 과제 목록](../db/teacher_list_assignments_v2.sql)

## 4단계. 통합 검수와 배포

1단계 스키마 적용 후 새 제출 RPC 적용 직전에 아래 쿼리를 실행한다. 진행 중이거나 재풀이 대기 중인 자동 응시 중 객관식 수가 0이거나 저장된 분모가 현재 객관식 수와 다른 행을 확인한다. 결과가 0건이면 제출 RPC를 배포한다.

```sql
with active_attempt_counts as (
  select a.id, a.status, a.total_items,
         count(ti.id) filter (where ti.item_type = 'objective') as objective_count
  from auto_grading.attempts a
  join auto_grading.test_sets ts
    on ts.id = a.test_set_id and ts.source_type <> 'manual'
  left join auto_grading.test_items ti on ti.test_set_id = a.test_set_id
  where a.status in ('in_progress', 'awaiting_retry')
  group by a.id
)
select id, status, total_items, objective_count
from active_attempt_counts
where objective_count = 0 or total_items is distinct from objective_count;
```

결과가 있으면 기존 채점 경로에서 제출을 마치거나 개별 응시의 데이터 정합성을 복구한 뒤 쿼리를 다시 실행한다. 교사 화면의 전체 초기화는 응시 분모를 보존하므로, 초기화한 건도 조회 결과가 해소됐는지 확인해야 한다. `SELECT count(*) FROM auto_grading.attempts WHERE total_items = 0`으로 과거 이력 비교 대상을 확인한다.

이력 함수 교체 직전에는 같은 스키마에서 아래 쿼리를 실행해 현재 이력의 분모와 새 분모를 비교한다. 혼합 등록 전 정상 기존 데이터의 기대 결과는 0건이다. 차이가 나오면 시험지 문항 수와 응시 스냅샷을 대조해 각 원인과 처리 결과를 검증 기록에 남긴다.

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
  select ti.test_set_id,
         count(*) as all_count,
         count(*) filter (where ti.item_type = 'objective') as objective_count
  from auto_grading.test_items ti
  group by ti.test_set_id
),
compared as (
  select a.id as assignment_id, ts.title, ts.source_type,
         l.total_items as attempt_total, c.all_count, c.objective_count,
         ts.total_items as test_set_total,
         coalesce(nullif(c.all_count, 0), l.total_items, ts.total_items, 0) as old_denominator,
         coalesce(nullif(l.total_items, 0),
                  case when ts.source_type <> 'manual' then nullif(c.objective_count, 0) end,
                  ts.total_items, 0) as new_denominator
  from auto_grading.assignments a
  join auto_grading.test_sets ts on ts.id = a.test_set_id
  left join latest l on l.assignment_id = a.id
  left join counts c on c.test_set_id = a.test_set_id
  where a.closed_at is null or exists (
    select 1
    from auto_grading.attempts ended
    where ended.assignment_id = a.id and ended.status in ('completed', 'needs_review')
  )
)
select *
from compared
where old_denominator is distinct from new_denominator;
```

| 시나리오 | 통과 기준 |
| --- | --- |
| 기존 객관식 시험과 진행 중 응시 | 기존 CSV 등록, 답안 복원, 채점과 이력 조회가 기존 기록과 일치한다. |
| 10문항 중 주관식 2문항 | 1차 `6/8 · 75%`가 학생·교사 화면과 성취도 이력에 일치한다. 틀린 객관식 2개만 재풀이에 나오며 두 문제를 바로잡으면 `8/8 · 100%`다. 새로고침 후에도 표시와 재풀이 대상이 일치한다. |
| 1차 객관식 8문항 모두 정답 | 즉시 `completed`가 되고 `completed_at`이 기록된다. 과제는 `auto_completed_round1`로 닫히며 재풀이 목록은 비어 있다. 교사 목록에서도 만점으로 표시된다. |
| 1·2차에 주관식 번호를 포함한 API 직접 제출 | 각 라운드에서 요청이 거부된다. 정상 제출 후에도 주관식 `responses` 행은 0건이다. |
| 같은 표시 번호가 여러 섹션에 있는 혼합 시험 | 주관식 줄과 객관식 줄이 원래 순서에 표시되고, 내부 번호에 따라 올바른 객관식 문항만 채점·재풀이된다. |
| 주관식 표식과 CSV 검증 | `s`, `S`, ` S ` 모두 주관식으로 등록되고 정규화 값은 `s`다. `ss`, `s1`, 빈칸은 행 번호와 함께 거부한다. 전체 주관식 CSV는 등록이 거부되고, DB에 객관식 0문항 시험지가 있어도 자동 응시를 시작할 수 없다. |
| 문항 유형과 정답 불일치 | `subjective`와 숫자 정답, `objective`와 `s` 또는 `S` 조합을 DB에서 거부한다. |
| 첫 응시 이후 문항 구성 변경 | 문항 추가·삭제·유형 변경이 거부된다. 첫 응시와 문항 변경을 동시에 시도해도 저장된 분모와 객관식 수가 일치한다. |
| 시험지와 미응시 문항 삭제 | 응시가 있는 시험지 전체를 삭제하면 기존 연쇄 삭제가 정상 처리된다. 응시가 없는 시험지에서 문항을 삭제하면 전체 문항 수가 갱신된다. |
| 분모가 0인 과거 응시 | 성취도 이력의 문항 수와 점수가 배포 전과 일치한다. |
| 객관식 수와 응시 분모 불일치 | 1·2차 서버에서 전용 오류 코드를 반환하고 학생 화면이 문의 안내를 표시한다. 제출 내용과 응시 상태는 해당 요청으로 변경되지 않는다. |
| 교사 보정과 별도 수동 평가 | 혼합 시험의 교사 최종점수 입력 상한은 8이며 9는 거부된다. 수동 평가는 교사 발행·점수 입력으로 응시가 생성되고 등록된 전체 문항 수로 점수를 저장·수정한다. 응시 전 수동 과제의 학생 링크에서는 `NO_OBJECTIVE_ITEMS` 안내가 표시되고 빈 응시가 생기지 않는다. |

### 운영 실행 순서

1. 운영 Supabase SQL Editor에서 [1단계 스키마 마이그레이션](../db/mixed_subjective_stage1_schema.sql)을 적용한다. 이어서 위의 진행 중 응시 분모 점검과 이력 분모 비교를 실행하고 결과를 확인한다.
2. [응시 시작 RPC](../db/start_attempt_v2.sql), [1차 제출 RPC](../db/submit_round1_v2.sql), [2차 제출 RPC](../db/submit_round2_v2.sql), [성취도 이력 RPC](../db/course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql)를 순서대로 적용한다.
3. 기존 웹 호스팅에 [학생 답안 화면](../frontend/student-answer-omr-v4.html)을 배포한다. 배포 주소에서 캐시를 비우고 새로 열어 새 화면을 받는지 확인한 뒤 기존 객관식 과제의 학생 응시와 성취도 이력을 확인한다. [서울 평가일 감사](../db/audit_course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql)는 차단 건수 0을 확인한다.
4. [등록 RPC](../db/create_test_set_from_json.sql)를 Supabase에 적용하고 [관리자 CSV 업로드 화면](../frontend/testset-upload-v3.html)을 웹 호스팅에 배포한다. 이 시점부터 관리자 테스트 계정으로 혼합 CSV를 등록할 수 있다.
5. [최종 회귀 감사](../db/audit_answer_item_sections_stage8_final_regression.sql)를 실행해 `release_ready = true`를 확인한다. 최종 감사에서 자동 응시 분모는 객관식 문항 수, 수동 평가 분모는 등록된 전체 수와 비교한다. 시험지 전체 문항 수 자체는 전체 문항 행으로 확인한다.
6. 관리자 테스트용 혼합 과제를 테스트 학생 화면·교사 화면·성취도에서 검증하고, 그 결과를 확인한 뒤 실제 수강생에게 발행한다. 시험지 ID 기반 학생 링크는 발행 전에 열릴 수 있으므로 테스트용 링크는 검수 범위에서 사용한다.

1단계 완료 시 문항 유형, 정규화 트리거, DB 제약, 문항 변경 차단 범위를 리뷰한다. 실제 발행 전에는 과거 이력 비교를 포함한 통합 검수 결과와 배포 순서를 리뷰한다.
