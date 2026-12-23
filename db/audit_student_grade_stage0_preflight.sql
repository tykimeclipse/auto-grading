-- 학생 개별 학년 변경 0단계 · Supabase SQL Editor에서 관리자 DB 역할로 실행
-- 단일 SELECT. 결과 7행(section, details)만 검토한다. 운영 데이터 변경·RPC 실행 없음.
-- 함수 본문, 개인별 값, 정책 조건식, 비표준 입력 원문은 반환하지 않는다.
-- 실제 API 노출 설정, 사용 중인 클라이언트와 동적 SQL은 별도 확인이 필요하다.
with student_data as (
  select s.is_active,
         case when s.grade_level is null then 'null'
              when s.grade_level ~ '^[[:space:]]*$' then 'blank'
              when s.grade_level ~ '^(E[1-6]|[MH][1-3])$' then s.grade_level
              else 'nonstandard' end as grade,
         case when s.gender is null then 'null'
              when s.gender ~ '^[[:space:]]*$' then 'blank'
              when s.gender in ('M','F','남','여','OTHER','UNKNOWN') then s.gender
              else 'nonstandard' end as gender
  from auto_grading.students s
),
distribution as (
  select d.field, d.bucket, count(*) as total,
         count(*) filter (where is_active) as active,
         count(*) filter (where not is_active) as inactive
  from student_data
  cross join lateral (values ('grade', grade), ('gender', gender)) d(field, bucket)
  group by d.field, d.bucket
),
relations as (
  select c.oid, c.relname, c.relrowsecurity, c.relforcerowsecurity,
         row_security_active(c.oid) as current_query_filtered
  from pg_class c join pg_namespace n on n.oid = c.relnamespace
  where n.nspname = 'auto_grading'
    and c.relname in ('students','attempts','test_sets','student_grade_history')
    and c.relkind in ('r','p')
),
table_inventory as (
  select r.relname, r.relrowsecurity, r.relforcerowsecurity, r.current_query_filtered,
    (select jsonb_object_agg(a.attname, format_type(a.atttypid,a.atttypmod)
                || case when a.attnotnull then ' not null' else '' end)
     from pg_attribute a where a.attrelid = r.oid and a.attnum > 0 and not a.attisdropped) as columns,
    (select jsonb_agg(jsonb_build_object(
       'name', c.conname, 'type', c.contype, 'validated', c.convalidated,
       'definition_md5', md5(pg_get_constraintdef(c.oid)),
       'grade_or_gender', pg_get_constraintdef(c.oid) ~* 'grade_level|gender|student_grade_at_start',
       'source_constraint', case when r.relname='test_sets' and c.conname='chk_test_sets_source_type'
         then pg_get_constraintdef(c.oid) end) order by c.conname)
     from pg_constraint c where c.conrelid=r.oid) as constraints,
    (select jsonb_agg(jsonb_build_object(
       'name', t.tgname, 'enabled', t.tgenabled, 'function', t.tgfoid::regproc::text,
       'before_update', (t.tgtype & 18) = 18, 'before_insert', (t.tgtype & 6) = 6,
       'sets_updated_at', p.prosrc ~* 'new\.updated_at\s*(:=|=)',
       'source_md5', md5(btrim(replace(p.prosrc,chr(13),''),E' \n\t'))) order by t.tgname)
     from pg_trigger t join pg_proc p on p.oid=t.tgfoid
     where t.tgrelid=r.oid and not t.tgisinternal) as triggers,
    (select jsonb_agg(jsonb_build_object('command',pol.polcmd,
        'permissive',pol.polpermissive,'roles',pol.polroles,
        'using_filter',pol.polqual is not null,'with_check',pol.polwithcheck is not null))
     from pg_policy pol where pol.polrelid=r.oid) as policies,
    (select jsonb_object_agg(role_name, jsonb_build_object(
       'schema_usage', has_schema_privilege(role_name,'auto_grading','usage'),
       'select',has_table_privilege(role_name,r.oid,'select'),
       'insert',has_table_privilege(role_name,r.oid,'insert'),
       'update',has_table_privilege(role_name,r.oid,'update'),
       'delete',has_table_privilege(role_name,r.oid,'delete'),
       'grade_update',case when r.relname='students'
          then has_column_privilege(role_name,r.oid,'grade_level','update') end))
     from unnest(array['anon','authenticated','service_role']) roles(role_name)) as privileges
  from relations r
),
-- DB의 prosrc(달러 인용부 내부)와 저장소 원본을 동일하게 CR 제거, 양끝 공백 제거 후 비교.
-- start_attempt.sql과 start_attempt_v2.sql의 본문은 현재 동일하다.
expected(schema_name, fn, reference, body_md5) as (
  values
    ('auto_grading','start_attempt','start_attempt / v2','a0b39dda24917c257ead7e6d7aeaaecd'),
    ('auto_grading','teacher_upsert_manual_score','teacher_upsert_manual_score_v2','2da1c53bb865af7b09af9aead3376045'),
    ('auto_grading','teacher_upsert_manual_score','manual_assessment','0427aa1431723ed6019f970db61cd5a6'),
    ('auto_grading','teacher_list_students_for_management','stage5','5b1950b1940227f0467be05a0407fece'),
    ('auto_grading','teacher_get_student_detail','stage5','c34bb858c62394ae2d1dee42df41be15'),
    ('auto_grading','teacher_list_students_for_management','student_management_rpcs','9ff4eb465e87b80955613003989315e4'),
    ('auto_grading','teacher_get_student_detail','student_management_rpcs','6eeeb88f527f35566a30351e32af84a9'),
    ('auto_grading','teacher_update_student_metadata','student_management_rpcs','8cb07f5a5784854fa8a3bb5288931227'),
    ('auto_grading','teacher_set_student_active_state','student_management_rpcs','b4d27a913f7479dd904eabb3168e109f'),
    ('auto_grading','teacher_delete_student_safely','student_management_rpcs','ec2e0d38df77dce60e96e1f3bdfcbeb1'),
    ('auto_grading','teacher_register_student_with_course','teacher_register_student_with_course','d9bc0a02e3fe0f088637ab3fa560e2b0'),
    ('auto_grading','create_student','create_student','9bbb592e81babec6a08fd7f01c709cee'),
    ('public','create_student','create_student','b05d63e08eee96259097c6df4a7e6a5b'),
    ('auto_grading','teacher_list_assignments','teacher_list_assignments_v2','b177cf7548e23b4cc9018b89af24ca71'),
    ('auto_grading','teacher_list_students_for_assignment','teacher_list_students_for_assignment_v2','800b7cce5ee6186346843911f889462f'),
    ('auto_grading','assert_admin','assert_admin','c09a80ed6269f9f7077f6941ade1e8ea'),
    ('auto_grading','set_updated_at','schema','9c5cb25d02a3ae26735e199261d0c60e'),
    ('auto_grading','set_updated_at','courses / curriculum_units','56ec630461922e17f29df3593fa03347')
),
functions as (
  select p.oid, n.nspname as schema_name, p.proname as fn, p.pronargs,
         pg_get_function_identity_arguments(p.oid) as args, p.prosecdef,
         pg_get_function_result(p.oid) as result_type,
         exists(select from unnest(p.proconfig) setting where setting like 'search_path=%') as fixed_search_path,
         md5(btrim(replace(p.prosrc,chr(13),''),E' \n\t')) as body_md5,
         p.prosrc ~* '\massert_admin\s*\(' as checks_admin,
         p.prosrc ~* '\mauth\.uid\s*\(' as uses_uid,
         p.prosrc ~* '\msqlerrm\M' as uses_sqlerrm,
         replace(p.prosrc,'"','') ~* '\m(insert\s+into|update|delete\s+from|merge\s+into)\s+(only\s+)?(auto_grading\.)?students\M' as writes_students,
         replace(p.prosrc,'"','') ~* '\minsert\s+into\s+(auto_grading\.)?attempts\M' as inserts_attempts,
         p.prosrc ~* '\mnew\s*\.\s*grade_level\s*(:=|=)' as assigns_trigger_grade,
         p.prosrc ~* '\m(teacher_update_student_metadata|create_student|teacher_delete_student_safely)\s*\(' as calls_student_rpc,
         exists (select from aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
                 where a.grantee=0 and a.privilege_type='EXECUTE') as public_execute,
         has_function_privilege('anon',p.oid,'execute') as anon_execute,
         has_schema_privilege('anon',n.oid,'usage') as anon_schema_usage,
         has_function_privilege('authenticated',p.oid,'execute') as authenticated_execute,
         has_function_privilege('service_role',p.oid,'execute') as service_execute
  from pg_proc p join pg_namespace n on n.oid=p.pronamespace
  where n.nspname in ('auto_grading','public') and p.prokind in ('f','p')
),
inventory as (
  select f.*, e.reference
  from functions f left join expected e using(schema_name,fn,body_md5)
  where f.writes_students or f.inserts_attempts or f.calls_student_rpc or f.assigns_trigger_grade
     or exists (select from expected x where x.fn=f.fn and x.schema_name=f.schema_name)
),
function_counts as (
  select x.schema_name, x.fn, count(f.oid) as copies
  from (select distinct schema_name,fn from expected) x
  left join functions f using(schema_name,fn)
  group by x.schema_name,x.fn
),
results as (
  select 1 as seq,'students' as section,
    jsonb_build_object(
      'total',count(*),'active',count(*) filter(where is_active),
      'inactive',count(*) filter(where not is_active),
      'e1_review',count(*) filter(where grade='E1'),
      'missing_gender',count(*) filter(where gender in ('null','blank')),
      'e1_missing_gender',count(*) filter(where grade='E1' and gender in ('null','blank')),
      'nonstandard_or_missing_grade',count(*) filter(where grade in ('null','blank','nonstandard')),
      'distribution',coalesce((select jsonb_agg(to_jsonb(d) order by d.field,d.bucket)
                               from distribution d),'[]'::jsonb)
    ) as details
  from student_data

  union all
  select 2,'tables',jsonb_agg(to_jsonb(t) order by relname) from table_inventory t

  union all
  select 3,'functions',coalesce(jsonb_agg(to_jsonb(i)-'oid' order by i.schema_name,i.fn,i.args),'[]')
  from inventory i

  union all
  select 4,'registration_and_auth',jsonb_build_object(
    'auth_uid_exists',to_regprocedure('auth.uid()') is not null,
    'current_session_has_uid',auth.uid() is not null,
    'schema_setting_visible',current_setting('pgrst.db_schemas',true) is not null,
    'public_in_visible_setting', 'public' = any(regexp_split_to_array(current_setting('pgrst.db_schemas',true),'\s*,\s*')),
    'anonymous_registration_candidates',coalesce((
       select jsonb_agg(schema_name||'.'||fn||'('||args||')')
       from inventory where fn in ('create_student','teacher_register_student_with_course')
        and anon_schema_usage and anon_execute and not checks_admin),'[]'::jsonb),
    'confirm_api_settings_and_admin_session_separately',true)

  union all
  select 5,'baseline',jsonb_build_object(
    'student_courses',(select count(*) from auto_grading.student_courses),
    'assignments',(select count(*) from auto_grading.assignments),
    'attempts',(select count(*) from auto_grading.attempts),
    'responses',(select count(*) from auto_grading.responses),
    'links',(select count(*) from auto_grading.student_public_links),
    'test_sets_by_source',(select coalesce(jsonb_object_agg(bucket,n),'{}') from (
       select case when source_type in ('csv_upload','printed_sheet','published_book','problem_bank','manual')
                   then source_type else 'other' end as bucket,count(*) as n
       from auto_grading.test_sets group by 1) counts),
    'attempt_metrics',(select jsonb_build_object(
       'manual',count(*) filter(where ts.source_type='manual'),
       'active',count(*) filter(where a.status in ('in_progress','awaiting_retry')),
       'total_items',sum(a.total_items),'first_correct',sum(a.first_correct_count),
       'final_correct',sum(a.final_correct_count),
       'teacher_final_correct',sum(a.teacher_final_correct_count))
       from auto_grading.attempts a join auto_grading.test_sets ts on ts.id=a.test_set_id))

  union all
  select 6,'metadata_writers',jsonb_build_object(
    'seven_arg_count',count(*) filter(where fn='teacher_update_student_metadata' and pronargs=7),
    'eight_arg_count',count(*) filter(where fn='teacher_update_student_metadata' and pronargs=8),
    'known_eight_arg_contract',count(*) filter(where fn='teacher_update_student_metadata'
       and args='p_student_id uuid, p_name text, p_gender text, p_grade_level text, p_student_phone text, p_parent_phone text, p_address text, p_address_detail text'
       and reference='student_management_rpcs' and checks_admin and authenticated_execute)=1,
    'db_callers_or_writers',coalesce(jsonb_agg(schema_name||'.'||fn||'('||args||')')
       filter(where calls_student_rpc or writes_students or inserts_attempts or assigns_trigger_grade),'[]'::jsonb))
  from inventory

  union all
  select 7,'review_required',jsonb_build_object(
    'rls_filtered_tables',coalesce((select jsonb_agg(relname) from relations where current_query_filtered),'[]'),
    'missing_or_overloaded',coalesce((select jsonb_agg(to_jsonb(fc))
        from function_counts fc where copies<>1),'[]'),
    'unknown_bodies_or_paths',coalesce((select jsonb_agg(i.schema_name||'.'||i.fn||'('||i.args||')')
        from inventory i where reference is null),'[]'),
    'public_or_anon_teacher_execute',coalesce((select jsonb_agg(i.fn)
        from inventory i where i.fn like 'teacher\_%' and (public_execute or anon_execute)),'[]'),
    'direct_anon_or_authenticated_grade_update_grants',coalesce((
        select jsonb_agg(role_name) from unnest(array['anon','authenticated']) roles(role_name)
        where has_column_privilege(role_name,'auto_grading.students','grade_level','update')),'[]'::jsonb),
    'manual_review_required',true)
)
select section, details from results order by seq;
