-- 1단계 적용 후 관리자 SQL Editor에서 실행. SELECT만 수행한다.
-- 3행의 contract_passed가 모두 true여야 한다. 건수는 운영 중 자연 증가분을 고려해 0단계와 비교한다.
with history_schema as (
  select
    (select relrowsecurity and not row_security_active(oid)
       from pg_class where oid='auto_grading.student_grade_history'::regclass) as rls_enabled_admin_unfiltered,
    not exists (
      select from unnest(array['anon','authenticated','service_role']) roles(r)
      where has_table_privilege(r,'auto_grading.student_grade_history','SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
         or has_any_column_privilege(r,'auto_grading.student_grade_history','SELECT,INSERT,UPDATE,REFERENCES')
         or has_sequence_privilege(r,'auto_grading.student_grade_history_id_seq','USAGE,SELECT,UPDATE')
    ) as app_access_revoked,
    (select count(*)=8
     from (values ('id','bigint',true),('student_id','uuid',true),('previous_grade_level','text',false),
          ('new_grade_level','text',true),('change_reason','text',true),('effective_date','date',true),
          ('changed_at','timestamp with time zone',true),('changed_by','uuid',true)) x(col,typ,required)
     join pg_attribute a on a.attrelid='auto_grading.student_grade_history'::regclass
       and a.attname=x.col and not a.attisdropped and a.attnotnull=x.required
       and format_type(a.atttypid,a.atttypmod)=x.typ
       and (x.col<>'id' or a.attidentity='a')) as columns_ok,
    (select count(*) filter(where contype='p')=1
        and count(*) filter(where contype='f' and confrelid='auto_grading.students'::regclass and confdeltype='r')=1
        and count(*) filter(where contype='c' and conname in
            ('chk_grade_history_code','chk_grade_history_reason','chk_grade_history_changed'))=3
     from pg_constraint where conrelid='auto_grading.student_grade_history'::regclass and convalidated) as constraints_ok,
    exists(select from pg_index where indrelid='auto_grading.student_grade_history'::regclass
         and indexrelid=to_regclass('auto_grading.idx_student_grade_history_latest')
         and indisvalid and pg_get_indexdef(indexrelid) like '%(student_id, id DESC)%') as index_ok
),
capture as (
  select
    exists(select from pg_attribute where attrelid='auto_grading.attempts'::regclass
            and attname='student_grade_at_start' and atttypid='text'::regtype
            and not attnotnull and not atthasdef and not attisdropped) as column_ok,
    exists(select from pg_constraint where conrelid='auto_grading.attempts'::regclass
            and conname='chk_attempts_student_grade_at_start' and contype='c' and convalidated) as constraint_ok,
    exists(select from pg_trigger t join pg_proc p on p.oid=t.tgfoid
           where t.tgrelid='auto_grading.attempts'::regclass
             and t.tgname='trg_attempts_capture_student_grade' and t.tgenabled in ('O','A')
             and t.tgtype=23 and t.tgqual is null and t.tgattr=''::int2vector
             and p.oid=to_regprocedure('auto_grading.trg_attempts_capture_student_grade()')
             and not p.prosecdef and 'search_path=pg_catalog'=any(p.proconfig)
             and md5(btrim(replace(p.prosrc,chr(13),''),E' \n\t'))='827f11e920dd4bc693c5510c88e8c728'
             and not has_function_privilege('anon',p.oid,'EXECUTE')
             and not has_function_privilege('authenticated',p.oid,'EXECUTE')
             and not has_function_privilege('service_role',p.oid,'EXECUTE')) as trigger_ok
),
metrics as (
  select
    not (row_security_active('auto_grading.students') or row_security_active('auto_grading.attempts')
         or row_security_active('auto_grading.test_sets')) as unfiltered,
    (select count(*) from auto_grading.students) as students,
    (select count(*) from auto_grading.student_grade_history) as history_entries,
    (select count(*) from auto_grading.responses) as responses,
    count(*) as attempts, count(*) filter(where a.status in ('in_progress','awaiting_retry')) as active,
    count(*) filter(where ts.source_type='manual') as manual,
    count(a.student_grade_at_start) as captured,
    count(*) filter(where a.student_grade_at_start is not null and
      (ts.source_type='manual' or a.student_grade_at_start !~ '^(E[1-6]|[MH][1-3])$')) as invalid_captures,
    sum(a.total_items) as total_items, sum(a.first_correct_count) as first_correct,
    sum(a.final_correct_count) as final_correct,sum(a.teacher_final_correct_count) as teacher_final_correct
  from auto_grading.attempts a left join auto_grading.test_sets ts on ts.id=a.test_set_id
)
select 'history_schema' as section, to_jsonb(h)||jsonb_build_object('contract_passed',
  rls_enabled_admin_unfiltered and app_access_revoked and columns_ok and constraints_ok and index_ok) as details
from history_schema h
union all
select 'attempt_capture',to_jsonb(c)||jsonb_build_object('contract_passed',column_ok and constraint_ok and trigger_ok)
from capture c
union all
select 'metrics',to_jsonb(m)||jsonb_build_object('contract_passed',unfiltered and invalid_captures=0)
from metrics m;
