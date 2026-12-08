-- Submit filter of the hpc-compose local dev cluster (JobSubmitPlugins=lua).
--
-- sbatch asks the compute node to load the user's login environment when a job
-- is submitted with --get-user-env or with any explicit --export list
-- (--export=NONE, --export=VAR, and also --export=ALL,VAR=value). slurmd does
-- that in a new PID namespace. An unprivileged container may not create one,
-- and slurmd then exits instead of failing the job: the node goes down, the
-- job is requeued, and it takes the node down again when it restarts.
--
-- The compute nodes stay unprivileged, so such a job is refused here, at
-- submission, with the reason. A real cluster accepts it.

local function wants_login_environment(job_desc)
   local environment = job_desc.environment
   return environment ~= nil and environment["SLURM_GET_USER_ENV"] == "1"
end

function slurm_job_submit(job_desc, part_list, submit_uid)
   if wants_login_environment(job_desc) then
      slurm.log_user("%s",
         "the local dev cluster cannot load a login environment for a job: " ..
         "its compute nodes are unprivileged containers. Submit without " ..
         "--get-user-env and without an --export list (the default, " ..
         "--export=ALL, passes the submitting shell's environment), and set " ..
         "extra variables in the submitting shell or in the job script.")
      return slurm.ERROR
   end
   return slurm.SUCCESS
end

function slurm_job_modify(job_desc, job_rec, part_list, modify_uid)
   return slurm.SUCCESS
end

return slurm.SUCCESS
