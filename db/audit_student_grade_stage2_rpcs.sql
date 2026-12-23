-- 학생 학년 2단계 적용 후 관리자 SQL Editor에서 실행한다. 단일 SELECT, 변경 없음.
-- 결과 3행의 contract_passed를 확인한다. 기존 응시 기록 점검은 1단계 감사 SQL을 사용한다.
with expected(fn, args, body_md5) as (
  values
    ('_student_admin_id','','436817ad6a4bba3f28bec624fa2a362a'),
    ('_validate_student_grade_change','text,text,text,date,date,date','c3aa43522ec0684f21a4e67f8c001c35'),
    ('trg_students_guard_grade','','933a3e0a5a2b66c0f1173ebd068afce4'),
    ('teacher_change_student_grade','uuid,timestamptz,text,text,date','7c9753aa5eb2fc796e1fc79d98a001d1'),
    ('teacher_list_student_grade_history','uuid','a7376063b08f4e4d7f98bb0a9e067f96'),
    ('teacher_patch_student_profile','uuid,timestamptz,jsonb','4b3895e8f2e2206c5c23951555b9e7e9'),
    ('teacher_update_student_metadata','uuid,text,text,text,text,text,text,text','05a5d186ef3819f855c5165475c86e56'),
    ('teacher_set_student_active_state','uuid,boolean','8dd35ebda475b55cbf5eb7ce5325e4c4'),
    ('teacher_delete_student_safely','uuid','0174f8e6b564e55af58bb33ab9c233c2')
),
checks as (
  select e.fn,
    (select count(*) from pg_proc x where x.pronamespace='auto_grading'::regnamespace
       and x.proname=e.fn) as copies,
    coalesce(md5(btrim(replace(p.prosrc,chr(13),''),E' \n\t'))=e.body_md5
      and 'search_path=pg_catalog, pg_temp'=any(p.proconfig)
      and p.prosecdef=(e.fn like 'teacher\_%')
      and (not p.prosecdef or p.prorettype='jsonb'::regtype),false) as definition_ok,
    coalesce(not has_function_privilege('anon',p.oid,'execute')
      and not has_function_privilege('service_role',p.oid,'execute')
      and has_function_privilege('authenticated',p.oid,'execute')=(e.fn like 'teacher\_%')
      and not exists(select from aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
                     where a.grantee=0 and a.privilege_type='EXECUTE'),false) as privileges_ok
  from expected e left join pg_proc p
    on p.oid=to_regprocedure('auto_grading.'||e.fn||'('||e.args||')')
),
guards as (
  select exists(select from pg_trigger where tgrelid='auto_grading.students'::regclass
          and tgname='trg_students_guard_grade' and tgenabled in ('O','A')
          and tgtype=21 and tgqual is null and tgattr=''::int2vector
          and tgfoid=to_regprocedure('auto_grading.trg_students_guard_grade()')) as grade_guard,
    exists(select from pg_trigger where tgrelid='auto_grading.students'::regclass
          and tgenabled in ('O','A') and tgtype=19 and tgqual is null and tgattr=''::int2vector
          and tgfoid=to_regprocedure('auto_grading.set_updated_at()')) as version_trigger,
    (select bool_and(relrowsecurity) and count(*)=2 from pg_class where oid in
       ('auto_grading.students'::regclass,'auto_grading.student_grade_history'::regclass)) as rls_enabled,
    not exists(select from unnest(array['anon','authenticated','service_role']) roles(r)
       where has_any_column_privilege(r,'auto_grading.student_grade_history','SELECT,INSERT,UPDATE')
          or has_table_privilege(r,'auto_grading.student_grade_history','DELETE,TRUNCATE')) as history_private
),
ordered as (
  select h.*, row_number() over w as seq, lag(new_grade_level) over w as prior_grade,
    lag(effective_date) over w as prior_date, lead(id) over w is null as latest
  from auto_grading.student_grade_history h window w as (partition by student_id order by id)
),
metrics as (
  select count(*) as students,
    (select count(*) from ordered) as history_entries,
    (select count(*) from ordered where seq>1 and previous_grade_level is distinct from prior_grade)
      as broken_chains,
    (select count(*) from ordered where effective_date<prior_date) as reversed_dates,
    count(*) filter(where h.id is not null and s.grade_level is distinct from h.new_grade_level)
      as current_mismatches,
    not (row_security_active('auto_grading.students') or row_security_active('auto_grading.student_grade_history'))
      as unfiltered
  from auto_grading.students s left join ordered h on h.student_id=s.id and h.latest
)
select 'rpc_contracts' as section,jsonb_build_object(
    'contract_passed',bool_and(copies=1 and definition_ok and privileges_ok),
    'functions',jsonb_agg(to_jsonb(c) order by fn)) as details from checks c
union all
select 'write_guards',to_jsonb(g)||jsonb_build_object('contract_passed',
    grade_guard and version_trigger and rls_enabled and history_private) from guards g
union all
select 'history_integrity',to_jsonb(m)||jsonb_build_object('contract_passed',
    unfiltered and broken_chains=0 and reversed_dates=0 and current_mismatches=0) from metrics m;
