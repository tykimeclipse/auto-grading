-- 0단계 추가 점검 · 관리자 SQL Editor에서 단일 SELECT 실행, 결과 3행.
-- 권한과 RLS를 분리한다. 정책 원문·로그인 정보·사용자 데이터는 출력하지 않는다.
-- 상수 false 외의 조건은 통과한다고 가정하지 않고 검토 대상으로 분류한다.
with target_roles as (
  select oid, rolname, rolsuper or rolbypassrls as bypass
  from pg_roles where rolname in ('anon','authenticated')
),
targets as (
  select r.oid as role_id, r.rolname, c.oid as relid, c.relname,
    c.relrowsecurity and not r.bypass and
      (c.relforcerowsecurity or not pg_has_role(r.oid,c.relowner,'USAGE')) as rls_applies,
    has_schema_privilege(r.oid,c.relnamespace,'USAGE') as schema_usage,
    has_table_privilege(r.oid,c.oid,'TRUNCATE') as truncate_grant
  from target_roles r cross join pg_class c
  where c.oid in ('auto_grading.students'::regclass,'auto_grading.attempts'::regclass)
),
policies as (
  select t.role_id, t.relid, p.polcmd, p.polpermissive,
    coalesce(pg_get_expr(p.polqual,p.polrelid),'true') as using_expr,
    coalesce(pg_get_expr(p.polwithcheck,p.polrelid),
             pg_get_expr(p.polqual,p.polrelid),'true') as check_expr
  from targets t join pg_policy p on p.polrelid=t.relid
  where exists (select 1 from unnest(p.polroles) as x(grantee)
    where case when grantee=0 then true else pg_has_role(t.role_id,grantee,'USAGE') end)
),
operations as (
  select t.*, op.action,
    case when op.action='UPDATE' and t.relname='students'
           then has_column_privilege(t.role_id,t.relid,'grade_level','UPDATE')
         when op.action='DELETE' then has_table_privilege(t.role_id,t.relid,'DELETE')
         else has_any_column_privilege(t.role_id,t.relid,op.action) end as granted,
    pol.*
  from targets t
  cross join (values ('r','SELECT'),('a','INSERT'),('w','UPDATE'),('d','DELETE')) op(cmd,action)
  cross join lateral (
    select count(*) as applicable_policies,
      count(*) filter (where p.polpermissive and not (
        (op.cmd <> 'a' and p.using_expr='false') or
        (op.cmd in ('a','w') and p.check_expr='false'))) as possible_allow,
      count(*) filter (where not p.polpermissive and (
        (op.cmd <> 'a' and p.using_expr='false') or
        (op.cmd in ('a','w') and p.check_expr='false'))) as explicit_deny
    from policies p where p.role_id=t.role_id and p.relid=t.relid
      and p.polcmd::text in ('*',op.cmd)
  ) pol
),
access_summary as (
  select relname, rolname, rls_applies, truncate_grant,
    jsonb_object_agg(action,jsonb_build_object(
      'granted',granted,'policy_count',applicable_policies,
      'assessment',case when not schema_usage or not granted then 'no_grant'
        when not rls_applies then 'review_no_rls'
        when possible_allow=0 or explicit_deny>0 then 'rls_denied'
        else 'review_policy' end)) as operations
  from operations group by relname,rolname,rls_applies,truncate_grant
),
settings as (
  select distinct btrim(s) as schema_name
  from pg_db_role_setting d
  cross join lateral unnest(d.setconfig) cfg
  cross join lateral regexp_split_to_table(split_part(cfg,'=',2),',') s
  where d.setrole=to_regrole('authenticator') and d.setdatabase in
       (0,(select oid from pg_database where datname=current_database()))
    and split_part(cfg,'=',1)='pgrst.db_schemas'
),
rpc as (
  select n.nspname as schema_name,p.proname as fn,p.pronargs,p.prosecdef,
    p.prosrc ~* '\massert_admin\s*\(' as checks_admin,
    has_schema_privilege('anon',n.oid,'USAGE') and
      has_function_privilege('anon',p.oid,'EXECUTE') as anon_db_execute,
    case when exists(select from settings)
      then exists(select from settings s where s.schema_name=n.nspname) end as listed_in_db_settings
  from pg_proc p join pg_namespace n on p.pronamespace=n.oid
  where (n.nspname in ('public','auto_grading') and p.proname='create_student')
     or (n.nspname='auto_grading' and p.proname in
       ('teacher_update_student_metadata','teacher_set_student_active_state','teacher_delete_student_safely'))
),
triggers as (
  select t.tgrelid::regclass::text as target, t.tgname, t.tgenabled,
         pg_get_triggerdef(t.oid) as definition
  from pg_trigger t
  where t.tgrelid in ('auto_grading.attempts'::regclass,'auto_grading.students'::regclass)
    and not t.tgisinternal and t.tgfoid='auto_grading.set_updated_at()'::regprocedure
)
select 'table_access' as section, jsonb_agg(to_jsonb(a) order by relname,rolname) as details from access_summary a
union all
select 'rpc_access',jsonb_agg(to_jsonb(r) order by schema_name,fn) from rpc r
union all
select 'timestamp_triggers',jsonb_agg(to_jsonb(t) order by target,tgname) from triggers t;
