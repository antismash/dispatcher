"""Command line handling"""
import os

from antismash_models import AsyncJob

from dispatcher.errors import InvalidJobType

VALID_JOBTYPES = frozenset(("antismash8", "antismash9"))


def create_commandline(job, conf) -> list[str]:
    """Create the command line to run an antiSMASH job

    :param job: Job object representing the job to run
    :param conf: RunConfig object with the runtime configuration
    :return: A list of strings with the command line args
    """

    if job.jobtype not in VALID_JOBTYPES:
        raise InvalidJobType(job.jobtype)

    job_folder = _get_job_folder(job)

    args = [
        job.filename,
        '--cpus', str(conf.cpus),
        '--taxon', job.taxon,
        '--output-dir', job_folder,
        '--logfile', os.path.join(job_folder, '{}.log'.format(job.job_id)),
        '--debug',  # TODO: read this from the config later
        '--limit', str(conf.limit),
    ]

    if job.gff3:
        args.extend(['--genefinding-gff3', os.path.join(os.sep, 'input', job.gff3)])

    # All config that should work for both minimal and regular jobs needs to go above this line
    if job.jobtype == "antismash8" and job.minimal:
        args.append('--minimal')
        return args

    if job.asf:
        args.append('--asf')

    if job.hmmdetection_strictness:
        args.extend(['--hmmdetection-strictness', job.hmmdetection_strictness])

    if job.clusterhmmer:
        args.append('--clusterhmmer')
    if job.pfam2go:
        if '--clusterhmmer' not in args:
            args.append('--clusterhmmer')
        args.append('--pfam2go')

    if job.tigrfam:
        args.append('--tigrfam')

    if job.clusterblast:
        args.append('--cb-general')
    if job.knownclusterblast:
        args.append('--cb-knownclusters')
    if job.jobtype == "antismash8" and job.subclusterblast:
        args.append('--cb-subclusters')

    if job.subclusters:
        args.append('--subclusters')

    if job.cc_mibig:
        args.append('--cc-mibig')

    if job.genefinding_tool:
        if job.taxon == "fungi":
            args.extend(["--genefinding-tool", "none"])
        else:
            args.extend(['--genefinding-tool', job.genefinding_tool])
    else:
        args.extend(['--genefinding-tool', 'none'])

    if job.rre:
        args.append('--rre')
        if job.rre_minlength:
            args.extend(['--rre-minlength', str(job.rre_minlength)])
        if job.rre_cutoff:
            args.extend(['--rre-cutoff', str(job.rre_cutoff)])

    if job.sideloads:
        filenames = [os.path.join(os.sep, 'input', s) for s in job.sideloads]
        args.extend(['--sideload', ",".join(filenames)])

    if job.sideload_simple:
        args.extend(['--sideload-simple', job.sideload_simple])

    if job.tfbs:
        args.append('--tfbs')

    if job.ncbi_context:
        args.append('--html-ncbi-context')

    return args


def _get_job_folder(job: AsyncJob) -> str:
    """Get the folder to store the job into inside the container."""
    return os.path.join(os.sep, 'data', 'antismash', 'upload', job.job_id)
