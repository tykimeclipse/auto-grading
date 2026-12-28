-- ============================================================================
-- course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql
--
-- 기존 시험 기록의 평가일 기준과 혼합 시험지의 채점 분모를 통일한다.
--
-- 변경 범위:
--   - event_date는 Asia/Seoul 기준으로 계산
--   - 이력에 표시할 문항 수와 점수 재계산이 같은 채점 분모를 사용
--   - 혼합 시험지 1단계 스키마 적용 후 실행
--
-- 배포 후 실행:
--   1. audit_course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql
--   2. audit_course_enrollment_achievement_stage6_part2b_postcutover.sql
--
-- 재실행 규칙: 이 파일을 다시 실행하면
--   course_enrollment_achievement_stage7_part5_history_order_by_assigned_at.sql도
--   다시 실행한다. 생략하면 시험 기록의 발행일순 정렬이 되돌아간다.
-- ============================================================================

begin;

create or replace function auto_grading._student_achievement_history_core(
  p_student_id uuid,
  p_scope text,
  p_course_id uuid,
  p_limit integer
)
returns table (
  assignment_id uuid,
  test_set_id uuid,
  test_title text,
  source_type text,
  assigned_at timestamptz,
  event_date date,
  total_items integer,
  round1_correct_count integer,
  round1_score_percent numeric(5,1),
  round2_correct_count integer,
  round2_score_percent numeric(5,1),
  final_correct_count integer,
  final_score_percent numeric(5,1),
  teacher_final_score_percent numeric(5,1),
  last_activity_at timestamptz
)
language plpgsql
stable
security definer
set search_path to 'auto_grading', 'public'
as $function$
declare
  v_scope text := lower(btrim(coalesce(p_scope, '')));
begin
  if p_student_id is null then
    raise exception 'STUDENT_ID_REQUIRED'
      using errcode = 'P0001';
  end if;

  if v_scope not in ('all', 'course', 'unassigned') then
    raise exception 'INVALID_SCOPE'
      using errcode = 'P0001';
  end if;

  if v_scope = 'course' and p_course_id is null then
    raise exception 'COURSE_ID_REQUIRED_FOR_SCOPE'
      using errcode = 'P0001';
  end if;

  return query
  with base_assignments as (
    select
      a.id as assignment_id,
      a.test_set_id,
      coalesce(a.assigned_at, a.created_at) as assigned_at,
      a.updated_at as assignment_updated_at
    from auto_grading.assignments a
    where a.student_id = p_student_id
      and (
        a.closed_at is null
        or exists (
          select 1
          from auto_grading.attempts x
          where x.assignment_id = a.id
            and x.status in ('completed', 'needs_review')
        )
      )
      and (
        v_scope = 'all'
        or (v_scope = 'course' and a.course_id = p_course_id)
        or (v_scope = 'unassigned' and a.course_id is null)
      )
  ),
  test_item_counts as (
    select
      ti.test_set_id,
      count(*)::integer as objective_count
    from auto_grading.test_items ti
    where ti.item_type = 'objective'
      and ti.test_set_id in (select ba.test_set_id from base_assignments ba)
    group by ti.test_set_id
  ),
  ranked_attempts as (
    select
      at.assignment_id,
      at.total_items as attempt_total_items,
      at.first_correct_count,
      at.final_correct_count,
      at.teacher_final_correct_count,
      at.first_score_percent,
      at.final_score_percent,
      at.teacher_final_score_percent,
      at.started_at,
      at.round1_submitted_at,
      at.round2_submitted_at,
      at.completed_at,
      at.updated_at,
      row_number() over (
        partition by at.assignment_id
        order by coalesce(
          at.completed_at,
          at.round2_submitted_at,
          at.round1_submitted_at,
          at.updated_at,
          at.started_at
        ) desc
      ) as rn
    from auto_grading.attempts at
    where at.student_id = p_student_id
      and (
        v_scope = 'all'
        or (v_scope = 'course' and at.course_id = p_course_id)
        or (v_scope = 'unassigned' and at.course_id is null)
      )
  ),
  latest_attempt as (
    select *
    from ranked_attempts
    where rn = 1
  ),
  history_inputs as (
    select
      ba.assignment_id,
      ba.test_set_id,
      ts.title as test_title,
      ts.source_type,
      ba.assigned_at,
      ba.assignment_updated_at,
      la.started_at,
      la.round1_submitted_at,
      la.round2_submitted_at,
      la.completed_at,
      la.updated_at as attempt_updated_at,
      la.first_correct_count,
      la.final_correct_count,
      la.teacher_final_correct_count,
      la.first_score_percent,
      la.final_score_percent,
      la.teacher_final_score_percent,
      -- 분모가 0인 과거 응시는 문항 수로 보완한다. 수동 평가는 등록 당시 전체 수를 쓴다.
      coalesce(
        nullif(la.attempt_total_items, 0),
        case when ts.source_type <> 'manual' then nullif(tic.objective_count, 0) end,
        ts.total_items,
        0
      ) as total_items
    from base_assignments ba
    left join latest_attempt la on la.assignment_id = ba.assignment_id
    left join auto_grading.test_sets ts on ts.id = ba.test_set_id
    left join test_item_counts tic on tic.test_set_id = ba.test_set_id
  ),
  history_base as (
    select
      hi.assignment_id,
      hi.test_set_id,
      hi.test_title,
      hi.source_type,
      hi.assigned_at,
      (
        coalesce(
          hi.completed_at,
          hi.round2_submitted_at,
          hi.round1_submitted_at,
          hi.started_at,
          hi.assigned_at
        ) at time zone 'Asia/Seoul'
      )::date as event_date,
      hi.total_items,
      hi.first_correct_count as round1_correct_count,
      case
        when hi.round1_submitted_at is not null
          and hi.first_score_percent is not null
          then round(hi.first_score_percent::numeric, 1)
        when hi.round1_submitted_at is not null
          and hi.first_correct_count is not null
          and hi.total_items > 0
          then round(hi.first_correct_count::numeric * 100 / hi.total_items, 1)
        else null
      end as round1_score_percent,
      case
        when hi.source_type = 'manual' then null
        else hi.final_correct_count
      end as round2_correct_count,
      case
        when hi.source_type = 'manual' then null
        when hi.round2_submitted_at is not null
          and hi.final_score_percent is not null
          then round(hi.final_score_percent::numeric, 1)
        when hi.round2_submitted_at is not null
          and hi.final_correct_count is not null
          and hi.total_items > 0
          then round(hi.final_correct_count::numeric * 100 / hi.total_items, 1)
        else null
      end as round2_score_percent,
      case
        when hi.source_type = 'manual' then hi.teacher_final_correct_count
        else coalesce(hi.teacher_final_correct_count, hi.final_correct_count)
      end as final_correct_count,
      case
        when hi.source_type = 'manual'
          then round(hi.teacher_final_score_percent::numeric, 1)
        when coalesce(hi.teacher_final_score_percent, hi.final_score_percent) is not null
          then round(coalesce(hi.teacher_final_score_percent, hi.final_score_percent)::numeric, 1)
        when hi.total_items > 0
          then round(coalesce(hi.teacher_final_correct_count, hi.final_correct_count)::numeric * 100 / hi.total_items, 1)
        else null
      end as final_score_percent,
      case
        when hi.teacher_final_score_percent is not null
          then round(hi.teacher_final_score_percent::numeric, 1)
        when hi.teacher_final_correct_count is not null
          and hi.total_items > 0
          then round(hi.teacher_final_correct_count::numeric * 100 / hi.total_items, 1)
        else null
      end as teacher_final_score_percent,
      coalesce(
        hi.completed_at,
        hi.round2_submitted_at,
        hi.round1_submitted_at,
        hi.attempt_updated_at,
        hi.assignment_updated_at,
        hi.assigned_at
      ) as last_activity_at
    from history_inputs hi
  )
  select
    hb.assignment_id,
    hb.test_set_id,
    hb.test_title,
    hb.source_type,
    hb.assigned_at,
    hb.event_date,
    hb.total_items,
    hb.round1_correct_count,
    hb.round1_score_percent,
    hb.round2_correct_count,
    hb.round2_score_percent,
    hb.final_correct_count,
    hb.final_score_percent,
    hb.teacher_final_score_percent,
    hb.last_activity_at
  from history_base hb
  order by hb.last_activity_at desc, hb.assignment_id desc
  limit greatest(coalesce(p_limit, 200), 1);
end;
$function$;

revoke execute on function auto_grading._student_achievement_history_core(
  uuid,
  text,
  uuid,
  integer
) from public, anon, authenticated, service_role;

comment on function auto_grading._student_achievement_history_core(
  uuid,
  text,
  uuid,
  integer
) is '비공개 공통 코어. 범위별 시험 기록, 응시 기준 채점 문항 수와 Asia/Seoul 기준 평가일을 반환.';

notify pgrst, 'reload schema';

commit;

