-- Usuário só leitura do painel. O supabase/load.py troca {role} e {password} pelo usuário e senha de SUPABASE_DB_URL_RO.
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = {role_literal}) THEN
    CREATE ROLE {role} LOGIN;
  END IF;
END $$;
-- só LOGIN e senha: no Supabase o postgres não é superusuário e não pode mexer nos outros atributos (o padrão já é sem privilégio)
ALTER ROLE {role} WITH LOGIN PASSWORD {password};
GRANT USAGE ON SCHEMA dw TO {role};
GRANT SELECT ON ALL TABLES IN SCHEMA dw TO {role};
ALTER DEFAULT PRIVILEGES IN SCHEMA dw GRANT SELECT ON TABLES TO {role};
