-- 학생 개별 학년 변경 2단계. 1단계 검증 후 학생 편집·등록을 잠시 중지하고 적용한다.
-- 기존 전체 저장은 즉시 중단된다. 새 학생 종합관리 화면과 함께 전환한다.
-- 기존 목록/상세/수강·시험 함수, 등록 RPC의 실행 권한, 학생 원본은 변경하지 않는다.
begin;
set local lock_timeout = '5s';

do $$
begin
  if to_regclass('auto_grading.student_grade_history') is null
     or not exists (select from pg_trigger where tgrelid='auto_grading.attempts'::regclass
       and tgname='trg_attempts_capture_student_grade' and tgenabled in ('O','A'))
  then raise exception 'STUDENT_GRADE_STAGE1_REQUIRED'; end if;
  if exists (
    select from pg_proc where pronamespace='auto_grading'::regnamespace
      and proname='teacher_update_student_metadata'
      and oid <> 'auto_grading.teacher_update_student_metadata(uuid,text,text,text,text,text,text,text)'::regprocedure
  ) then raise exception 'UNEXPECTED_METADATA_OVERLOAD'; end if;
end;
$$;

-- 기존 앱의 관리자 검사 외에 실제 로그인 사용자 ID를 요구한다.
create or replace function auto_grading._student_admin_id()
returns uuid language plpgsql security invoker set search_path = pg_catalog, pg_temp
as $fn$
declare
  actor uuid := auth.uid();
begin
  if actor is null then raise insufficient_privilege; end if;
  perform auto_grading.assert_admin();
  return actor;
end;
$fn$;

create or replace function auto_grading._validate_student_grade_change(
  previous_grade text, new_grade text, reason text, effective date,
  registered date, last_effective date
) returns text language plpgsql security invoker set search_path = pg_catalog, pg_temp
as $fn$
declare
  grades constant text[] := array['E1','E2','E3','E4','E5','E6','M1','M2','M3','H1','H2','H3'];
begin
  if new_grade is null or not new_grade = any(grades) then return 'INVALID_GRADE'; end if;
  if new_grade = previous_grade then return 'UNCHANGED_GRADE'; end if;
  if reason is null or reason not in ('promotion','correction') then return 'INVALID_REASON'; end if;
  if reason='promotion' and new_grade is distinct from grades[array_position(grades,previous_grade)+1]
    then return 'INVALID_TRANSITION'; end if;
  if effective is null or effective < greatest(registered,last_effective)
    or effective > (clock_timestamp() at time zone 'Asia/Seoul')::date
    then return 'INVALID_EFFECTIVE_DATE'; end if;
  return null;
end;
$fn$;

-- 기존 시트·관리자 등록의 공통 최종 검사. 학년 외 편집은 미상 원본도 그대로 허용한다.
-- 변경 이력을 먼저 INSERT한 전용 경로만 기존 학년을 바꿀 수 있다.
create or replace function auto_grading.trg_students_guard_grade()
returns trigger language plpgsql security invoker set search_path = pg_catalog, pg_temp
as $fn$
declare
  latest auto_grading.student_grade_history%rowtype;
begin
  if tg_op='INSERT' then
    if new.grade_level is null or new.grade_level !~ '^(E[1-6]|[MH][1-3])$' then
      raise exception 'INVALID_GRADE' using errcode='23514';
    end if;
  elsif new.grade_level is distinct from old.grade_level then
    select * into latest from auto_grading.student_grade_history
      where student_id=old.id order by id desc limit 1;
    if not found or latest.previous_grade_level is distinct from old.grade_level
       or latest.new_grade_level is distinct from new.grade_level then
      raise exception 'GRADE_HISTORY_REQUIRED' using errcode='23514';
    end if;
  end if;
  return new;
end;
$fn$;

create or replace trigger trg_students_guard_grade
after insert or update on auto_grading.students
for each row execute function auto_grading.trg_students_guard_grade();

revoke execute on function auto_grading._student_admin_id(),
  auto_grading._validate_student_grade_change(text,text,text,date,date,date),
  auto_grading.trg_students_guard_grade()
  from public, anon, authenticated, service_role;

create or replace function auto_grading.teacher_change_student_grade(
  p_student_id uuid, p_expected_updated_at timestamptz, p_new_grade_level text,
  p_change_reason text, p_effective_date date
) returns jsonb language plpgsql security definer set search_path = pg_catalog, pg_temp
as $fn$
declare
  actor uuid;
  s auto_grading.students%rowtype;
  last_date date;
  problem text;
  history_id bigint;
begin
  actor := auto_grading._student_admin_id();
  select * into s from auto_grading.students where id=p_student_id for update;
  if not found then return jsonb_build_object('ok',false,'code','STUDENT_NOT_FOUND'); end if;
  if p_expected_updated_at is null or p_expected_updated_at is distinct from s.updated_at then
    return jsonb_build_object('ok',false,'code','STALE_STUDENT');
  end if;
  select effective_date into last_date from auto_grading.student_grade_history
    where student_id=s.id order by id desc limit 1;
  problem := auto_grading._validate_student_grade_change(
    s.grade_level,p_new_grade_level,p_change_reason,p_effective_date,
    (s.created_at at time zone 'Asia/Seoul')::date,last_date);
  if problem is not null then return jsonb_build_object('ok',false,'code',problem); end if;

  insert into auto_grading.student_grade_history
    (student_id,previous_grade_level,new_grade_level,change_reason,effective_date,changed_by)
  values (s.id,s.grade_level,p_new_grade_level,p_change_reason,p_effective_date,actor)
  returning id into strict history_id;

  update auto_grading.students set grade_level=p_new_grade_level
  where id=s.id returning * into strict s;
  if s.grade_level is distinct from p_new_grade_level then raise exception 'GRADE_NOT_SAVED'; end if;

  return jsonb_build_object('ok',true,'student_id',s.id,'grade_level',s.grade_level,
    'updated_at',s.updated_at,'history_id',history_id);
exception
  when insufficient_privilege then
    return jsonb_build_object('ok',false,'code','FORBIDDEN','error','관리자 권한이 필요합니다.');
  when others then
    return jsonb_build_object('ok',false,'code','INTERNAL_ERROR','error','학생 정보 처리에 실패했습니다.');
end;
$fn$;

create or replace function auto_grading.teacher_list_student_grade_history(
  p_student_id uuid
) returns jsonb language plpgsql security definer set search_path = pg_catalog, pg_temp
as $fn$
declare
  actor uuid;
  items jsonb;
begin
  actor := auto_grading._student_admin_id();
  if not exists(select from auto_grading.students where id=p_student_id) then
    return jsonb_build_object('ok',false,'code','STUDENT_NOT_FOUND');
  end if;
  select coalesce(jsonb_agg(jsonb_build_object(
      'previous_grade_level',previous_grade_level,'new_grade_level',new_grade_level,
      'change_reason',change_reason,'effective_date',effective_date,'changed_at',changed_at
    ) order by id desc),'[]'::jsonb)
  into items from auto_grading.student_grade_history where student_id=p_student_id;
  return jsonb_build_object('ok',true,'items',items);
exception
  when insufficient_privilege then
    return jsonb_build_object('ok',false,'code','FORBIDDEN','error','관리자 권한이 필요합니다.');
  when others then
    return jsonb_build_object('ok',false,'code','INTERNAL_ERROR','error','학생 정보 처리에 실패했습니다.');
end;
$fn$;

create or replace function auto_grading.teacher_patch_student_profile(
  p_student_id uuid, p_expected_updated_at timestamptz, p_changes jsonb
) returns jsonb language plpgsql security definer set search_path = pg_catalog, pg_temp
as $fn$
declare
  actor uuid;
  s auto_grading.students%rowtype;
begin
  actor := auto_grading._student_admin_id();
  if jsonb_typeof(p_changes) is distinct from 'object' or p_changes='{}'::jsonb then
    return jsonb_build_object('ok',false,'code','INVALID_PATCH');
  end if;
  if exists(select from jsonb_each(p_changes) where
       key not in ('name','gender','student_phone','parent_phone','address','address_detail')
       or jsonb_typeof(value) not in ('string','null')) then
    return jsonb_build_object('ok',false,'code','INVALID_PATCH');
  end if;
  if p_changes ? 'name' and coalesce(p_changes->>'name','') ~ '^[[:space:]]*$' then
    return jsonb_build_object('ok',false,'code','INVALID_NAME');
  end if;
  if p_changes->>'gender' not in ('M','F','OTHER','UNKNOWN') then
    return jsonb_build_object('ok',false,'code','INVALID_GENDER');
  end if;
  select * into s from auto_grading.students where id=p_student_id for update;
  if not found then return jsonb_build_object('ok',false,'code','STUDENT_NOT_FOUND'); end if;
  if p_expected_updated_at is null or p_expected_updated_at is distinct from s.updated_at then
    return jsonb_build_object('ok',false,'code','STALE_STUDENT');
  end if;
  -- jsonb_populate_record는 누락된 키를 유지하며 명시적 JSON null만 지운다.
  s := jsonb_populate_record(s,p_changes);
  update auto_grading.students set
    name=case when p_changes ? 'name' then btrim(s.name) else s.name end,
    gender=s.gender, student_phone=s.student_phone, parent_phone=s.parent_phone,
    address=s.address, address_detail=s.address_detail
  where id=s.id returning * into strict s;
  return jsonb_build_object('ok',true,'student_id',s.id,'updated_at',s.updated_at);
exception
  when insufficient_privilege then
    return jsonb_build_object('ok',false,'code','FORBIDDEN','error','관리자 권한이 필요합니다.');
  when others then
    return jsonb_build_object('ok',false,'code','INTERNAL_ERROR','error','학생 정보 처리에 실패했습니다.');
end;
$fn$;

-- 기존 화면에서 아직 호출하는 8인자 계약. 운영에는 7인자 오버로드가 없다.

create or replace function auto_grading.teacher_update_student_metadata(
  p_student_id uuid, p_name text default null, p_gender text default null,
  p_grade_level text default null, p_student_phone text default null,
  p_parent_phone text default null, p_address text default null, p_address_detail text default null
) returns jsonb language plpgsql security definer set search_path = pg_catalog, pg_temp
as $fn$
declare
  actor uuid;
begin
  actor := auto_grading._student_admin_id();
  return jsonb_build_object('ok',false,'code','CLIENT_UPDATE_REQUIRED',
    'error','저장 방식이 변경되었습니다. 화면을 새로고침한 후 다시 수정해 주세요.');
exception
  when insufficient_privilege then
    return jsonb_build_object('ok',false,'code','FORBIDDEN','error','관리자 권한이 필요합니다.');
  when others then
    return jsonb_build_object('ok',false,'code','INTERNAL_ERROR','error','학생 정보 처리에 실패했습니다.');
end;
$fn$;

create or replace function auto_grading.teacher_set_student_active_state(
  p_student_id uuid, p_is_active boolean
) returns jsonb language plpgsql security definer set search_path = pg_catalog, pg_temp
as $fn$
declare
  actor uuid;
  version timestamptz;
begin
  actor := auto_grading._student_admin_id();
  if p_is_active is null then return jsonb_build_object('ok',false,'code','INVALID_STATE'); end if;
  update auto_grading.students set is_active=p_is_active where id=p_student_id
    returning updated_at into version;
  if not found then return jsonb_build_object('ok',false,'code','STUDENT_NOT_FOUND'); end if;
  return jsonb_build_object('ok',true,'student_id',p_student_id,'is_active',p_is_active,'updated_at',version);
exception
  when insufficient_privilege then
    return jsonb_build_object('ok',false,'code','FORBIDDEN','error','관리자 권한이 필요합니다.');
  when others then
    return jsonb_build_object('ok',false,'code','INTERNAL_ERROR','error','학생 정보 처리에 실패했습니다.');
end;
$fn$;

create or replace function auto_grading.teacher_delete_student_safely(
  p_student_id uuid
) returns jsonb language plpgsql security definer set search_path = pg_catalog, pg_temp
as $fn$
declare
  actor uuid;
  counts jsonb;
  student_name text;
begin
  actor := auto_grading._student_admin_id();
  select name into student_name from auto_grading.students where id=p_student_id for update;
  if not found then return jsonb_build_object('ok',false,'code','STUDENT_NOT_FOUND'); end if;
  select jsonb_build_object(
    'attempts',(select count(*) from auto_grading.attempts where student_id=p_student_id),
    'assignments',(select count(*) from auto_grading.assignments where student_id=p_student_id),
    'courses',(select count(*) from auto_grading.student_courses where student_id=p_student_id),
    'public_links',(select count(*) from auto_grading.student_public_links where student_id=p_student_id),
    'grade_history',(select count(*) from auto_grading.student_grade_history where student_id=p_student_id)
  ) into counts;
  if exists(select from jsonb_each_text(counts) where value::bigint>0) then
    return jsonb_build_object('ok',false,'code','DELETE_BLOCKED','blocked',true,
      'name',student_name,'counts',counts,'error',format(
        '%s 학생의 응시 %s건, 과제 %s건, 수강 %s건, 링크 %s건, 학년 이력 %s건이 있어 삭제할 수 없습니다.',
        student_name,counts->>'attempts',counts->>'assignments',counts->>'courses',
        counts->>'public_links',counts->>'grade_history'));
  end if;
  delete from auto_grading.students where id=p_student_id returning name into strict student_name;
  return jsonb_build_object('ok',true,'name',student_name,'student_id',p_student_id);
exception
  when insufficient_privilege then
    return jsonb_build_object('ok',false,'code','FORBIDDEN','error','관리자 권한이 필요합니다.');
  when others then
    return jsonb_build_object('ok',false,'code','INTERNAL_ERROR','error','학생 정보 처리에 실패했습니다.');
end;
$fn$;

revoke execute on function
  auto_grading.teacher_change_student_grade(uuid,timestamptz,text,text,date),
  auto_grading.teacher_list_student_grade_history(uuid),
  auto_grading.teacher_patch_student_profile(uuid,timestamptz,jsonb),
  auto_grading.teacher_update_student_metadata(uuid,text,text,text,text,text,text,text),
  auto_grading.teacher_set_student_active_state(uuid,boolean),
  auto_grading.teacher_delete_student_safely(uuid)
  from public, anon, service_role;
grant execute on function
  auto_grading.teacher_change_student_grade(uuid,timestamptz,text,text,date),
  auto_grading.teacher_list_student_grade_history(uuid),
  auto_grading.teacher_patch_student_profile(uuid,timestamptz,jsonb),
  auto_grading.teacher_update_student_metadata(uuid,text,text,text,text,text,text,text),
  auto_grading.teacher_set_student_active_state(uuid,boolean),
  auto_grading.teacher_delete_student_safely(uuid)
  to authenticated;
comment on function auto_grading.teacher_update_student_metadata(uuid,text,text,text,text,text,text,text)
  is '구버전 저장 중단. 새로고침 안내만 반환한다.';
notify pgrst, 'reload schema';
commit;
