-- ============================================================================
-- course_enrollment_achievement_stage7_part5_history_order_by_assigned_at.sql
--
-- 성취도 화면의 시험 기록을 발행일(assigned_at) 최신순으로 정렬한다.
--
-- 이전에는 학생의 제출 시각(last_activity_at) 순이라 학생마다 순서가 달랐다.
--
-- 변경 범위:
--   - _student_achievement_history_core: p_limit으로 자르기 전의 정렬
--   - get_student_achievement_by_code: 화면에 전달하는 history 배열의 정렬
--   - 반환 구조, 점수, 누적 성취도, 권한, 데이터는 바꾸지 않는다.
--
-- 정렬 기준:
--   1. assigned_at 최신순. 단일 평가(manual)는 처음 입력한 평가일이 저장돼 있다.
--   2. 시험 제목 오름차순. 단일 평가는 시각 없이 날짜만 저장돼 동률이 생길 수 있다.
--   3. assignment_id
--
-- 적용 화면: 학생 성취도, 교사용 학생관리 (같은 함수를 사용)
--
-- 선행 조건: stage7 part 3 적용 후 실행. 여러 번 실행해도 된다.
-- 재실행 규칙: stage6 part 2A 또는 stage7 part 3을 다시 실행하면 정렬이
--   되돌아가므로 이 파일을 마지막에 다시 실행한다.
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
  order by hb.assigned_at desc, hb.test_title asc, hb.assignment_id desc
  limit greatest(coalesce(p_limit, 200), 1);
end;
$function$;

create or replace function auto_grading.get_student_achievement_by_code(
  p_student_code text,
  p_scope text,
  p_course_id uuid,
  p_limit integer default 200
)
returns jsonb
language plpgsql
security definer
set search_path to 'auto_grading', 'public'
as $function$
declare
  v_student_id uuid;
  v_scope text := lower(btrim(coalesce(p_scope, '')));
  v_course_name text;
  v_course_is_active boolean;
  v_is_unassigned boolean := false;
  v_stats_payload jsonb;
  v_history jsonb := '[]'::jsonb;
begin
  if current_setting('role', true) = 'authenticated' then
    perform auto_grading.assert_admin();
  end if;

  select s.id
    into v_student_id
  from auto_grading.students s
  where s.student_code = btrim(p_student_code)
    and coalesce(s.is_active, true);

  if v_student_id is null then
    raise exception 'STUDENT_NOT_FOUND'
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

  if v_scope = 'all' then
    v_course_name := '전체 누적';
    v_course_is_active := null;
  elsif v_scope = 'unassigned' then
    v_course_name := '강좌 미지정 과거 기록';
    v_course_is_active := false;
    v_is_unassigned := true;
  else
    select c.course_name, c.is_active
      into v_course_name, v_course_is_active
    from auto_grading.courses c
    where c.id = p_course_id;

    if not found then
      raise exception 'COURSE_NOT_FOUND'
        using errcode = 'P0001';
    end if;

    if not (
      exists (
        select 1
        from auto_grading.student_courses sc
        where sc.student_id = v_student_id
          and sc.course_id = p_course_id
      )
      or exists (
        select 1
        from auto_grading.assignments a
        where a.student_id = v_student_id
          and a.course_id = p_course_id
      )
      or exists (
        select 1
        from auto_grading.attempts at
        where at.student_id = v_student_id
          and at.course_id = p_course_id
      )
    ) then
      raise exception 'ACHIEVEMENT_COURSE_NOT_FOUND'
        using errcode = 'P0001';
    end if;
  end if;

  v_stats_payload := auto_grading._student_achievement_stats_core(
    v_student_id,
    v_scope,
    p_course_id
  );

  select coalesce(
    jsonb_agg(
      to_jsonb(h)
      order by h.assigned_at desc, h.test_title asc, h.assignment_id desc
    ),
    '[]'::jsonb
  )
  into v_history
  from auto_grading._student_achievement_history_core(
    v_student_id,
    v_scope,
    p_course_id,
    p_limit
  ) h;

  return jsonb_build_object(
    'scope', v_scope,
    'course', jsonb_build_object(
      'course_id', case when v_scope = 'course' then p_course_id else null end,
      'course_name', v_course_name,
      'course_is_active', v_course_is_active,
      'is_unassigned', v_is_unassigned
    ),
    'stats', v_stats_payload -> 'stats',
    'history', v_history
  );
end;
$function$;

notify pgrst, 'reload schema';

commit;
