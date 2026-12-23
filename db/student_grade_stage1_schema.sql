-- 학생 개별 학년 변경 1단계. 0단계 권한·RLS 검토 후 관리자 SQL Editor에서 실행.
-- 기존 학생/응시 UPDATE, 과거 학년 추정, 기존 함수·권한 변경 없음.
-- 적용 시각은 배포 기록에 남긴다. 학년 변경 쓰기는 2단계에서 전환한다.
begin;
set local lock_timeout = '5s';

create table if not exists auto_grading.student_grade_history (
  id bigint generated always as identity primary key,
  student_id uuid not null references auto_grading.students(id) on delete restrict,
  previous_grade_level text,
  new_grade_level text not null,
  change_reason text not null,
  effective_date date not null,
  changed_at timestamptz not null default clock_timestamp(),
  changed_by uuid not null default auth.uid(),
  constraint chk_grade_history_code check (new_grade_level ~ '^(E[1-6]|[MH][1-3])$'),
  constraint chk_grade_history_changed check (previous_grade_level is distinct from new_grade_level),
  constraint chk_grade_history_reason check (change_reason in ('promotion','correction'))
);

-- 이미 같은 이름의 다른 구조가 있으면 그 객체의 권한이나 데이터를 건드리지 않는다.
do $$
begin
  if exists (
    select from (values
      ('id','bigint',true), ('student_id','uuid',true), ('previous_grade_level','text',false),
      ('new_grade_level','text',true), ('change_reason','text',true), ('effective_date','date',true),
      ('changed_at','timestamp with time zone',true), ('changed_by','uuid',true)
    ) x(col,typ,required)
    left join pg_attribute a on a.attrelid='auto_grading.student_grade_history'::regclass
      and a.attname=x.col and not a.attisdropped
    where a.attnum is null or format_type(a.atttypid,a.atttypmod)<>x.typ
       or a.attnotnull<>x.required or (x.col='id' and a.attidentity<>'a')
  ) or (select count(*) from pg_constraint
        where conrelid='auto_grading.student_grade_history'::regclass and convalidated
          and (conname in ('chk_grade_history_code','chk_grade_history_changed','chk_grade_history_reason')
            or (contype='f' and confrelid='auto_grading.students'::regclass and confdeltype='r')
            or contype='p'))<>5
  then raise exception 'GRADE_HISTORY_SCHEMA_CONFLICT'; end if;
end;
$$;

create index if not exists idx_student_grade_history_latest
  on auto_grading.student_grade_history(student_id, id desc);
alter table auto_grading.student_grade_history enable row level security;
revoke all on table auto_grading.student_grade_history from public, anon, authenticated, service_role;
revoke all on sequence auto_grading.student_grade_history_id_seq from public, anon, authenticated, service_role;

-- 1단계에서는 컬럼과 트리거만 추가한다. 등록 학년은 시험지 학년과 독립적이다.
alter table auto_grading.attempts add column if not exists student_grade_at_start text;

do $$
begin
  if not exists (
    select from pg_attribute where attrelid='auto_grading.attempts'::regclass
      and attname='student_grade_at_start' and atttypid='text'::regtype
      and not attnotnull and not atthasdef and not attisdropped
  ) then raise exception 'ATTEMPT_GRADE_COLUMN_CONFLICT'; end if;
  if exists (
    select from auto_grading.attempts a
    join auto_grading.test_sets ts on ts.id=a.test_set_id
    where a.student_grade_at_start is not null
      and (ts.source_type='manual' or a.student_grade_at_start !~ '^(E[1-6]|[MH][1-3])$')
  ) then raise exception 'ATTEMPT_GRADE_DATA_CONFLICT'; end if;
  if not exists (
    select from pg_constraint where conrelid='auto_grading.attempts'::regclass
      and conname='chk_attempts_student_grade_at_start'
  ) then
    alter table auto_grading.attempts add constraint chk_attempts_student_grade_at_start
      check (student_grade_at_start ~ '^(E[1-6]|[MH][1-3])$');
  end if;
end;
$$;

-- 기존 응시 생성 RPC 두 종류 모두 SECURITY DEFINER로 실행한다.
-- 별도 권한 상승이나 학생 행 잠금 없이 해당 INSERT에서 보이는 학년을 기록한다.
create or replace function auto_grading.trg_attempts_capture_student_grade()
returns trigger
language plpgsql
security invoker
set search_path = pg_catalog
as $function$
begin
  if tg_op = 'UPDATE' then
    if new.student_grade_at_start is distinct from old.student_grade_at_start then
      raise exception 'ATTEMPT_START_GRADE_IMMUTABLE' using errcode='23514';
    end if;
    return new;
  end if;

  new.student_grade_at_start := null;
  select s.grade_level into new.student_grade_at_start
  from auto_grading.students s
  join auto_grading.test_sets ts on ts.id = new.test_set_id
  where s.id = new.student_id and ts.source_type <> 'manual'
    and s.grade_level ~ '^(E[1-6]|[MH][1-3])$';
  return new;
end;
$function$;

revoke execute on function auto_grading.trg_attempts_capture_student_grade()
  from public, anon, authenticated, service_role;

create or replace trigger trg_attempts_capture_student_grade
before insert or update on auto_grading.attempts
for each row execute function auto_grading.trg_attempts_capture_student_grade();

comment on column auto_grading.attempts.student_grade_at_start
  is '새 자동 응시 시작 시 등록 학년. 기존 응시·수동 평가·미상은 NULL. 소급 갱신하지 않는다.';
comment on table auto_grading.student_grade_history
  is '학생 학년 변경 이력. 이전 값은 원문 보존. 적용일은 기록용이고 실제 처리 시각과 구별한다.';
notify pgrst, 'reload schema';
commit;
