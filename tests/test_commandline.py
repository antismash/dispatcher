"""Test antiSMASH command line generation"""
import pytest
from antismash_models import SyncJob as Job

from dispatcher.cmdline import VALID_JOBTYPES, InvalidJobType, create_commandline

COMMON_EXPECTED_ARGS = [
        'fake.gbk',
        '--cpus', '1',
        '--taxon', 'bacteria',
        '--output-dir', '/data/antismash/upload/bacteria-fake',
        '--logfile', '/data/antismash/upload/bacteria-fake/bacteria-fake.log',
        '--debug',
        '--limit', '1000',
]
GENEFINDING_ARGS = ['--genefinding-tool', 'none',]

DEFAULT_JOBTYPE = "antismash9"


def test_create_commandline(conf, db):
    job = Job(db, 'bacteria-fake')
    job.jobtype = DEFAULT_JOBTYPE
    job.filename = 'fake.gbk'

    expected = COMMON_EXPECTED_ARGS + GENEFINDING_ARGS

    cmdline = create_commandline(job, conf)
    assert cmdline == expected


def test_create_commandline_gff3(conf, db):
    job = Job(db, 'bacteria-fake')
    job.jobtype = DEFAULT_JOBTYPE
    job.filename = 'fake.fa'
    job.gff3 = 'fake.gff'

    expected = ["fake.fa"] + COMMON_EXPECTED_ARGS[1::] + [
        "--genefinding-gff3", "/input/fake.gff"
    ] + GENEFINDING_ARGS

    cmdline = create_commandline(job, conf)
    assert cmdline == expected


def test_create_commandline_pfam2go_adds_clusterhmmer(conf, db):
    job = Job(db, 'bacteria-fake')
    job.jobtype = DEFAULT_JOBTYPE
    job.filename = 'fake.gbk'
    job.pfam2go = True

    expected = COMMON_EXPECTED_ARGS + [
        '--clusterhmmer',
        '--pfam2go',
    ] + GENEFINDING_ARGS

    cmdline = create_commandline(job, conf)
    assert cmdline == expected


def test_create_commandline_cassis_override(conf, db):
    conf.run_cassis = False

    job = Job(db, 'fungi-fake')
    job.jobtype = DEFAULT_JOBTYPE
    job.filename = 'fake.gbk'
    job.cassis = True

    expected = [
        'fake.gbk',
        '--cpus', '1',
        '--taxon', 'fungi',
        '--output-dir', '/data/antismash/upload/fungi-fake',
        '--logfile', '/data/antismash/upload/fungi-fake/fungi-fake.log',
        '--debug',
        '--limit', '1000',
    ] + GENEFINDING_ARGS

    cmdline = create_commandline(job, conf)
    assert cmdline == expected


def test_create_commandline_tbfs(conf, db):
    job = Job(db, 'bacteria-fake')
    job.jobtype = DEFAULT_JOBTYPE
    job.filename = "fake.gbk"
    job.tfbs = True

    expected = COMMON_EXPECTED_ARGS + GENEFINDING_ARGS + [
        '--tfbs',
    ]

    cmdline = create_commandline(job, conf)
    assert cmdline == expected


def test_create_commandline_all_options(conf, db):
    job = Job(db, 'bacteria-fake')
    job.jobtype = DEFAULT_JOBTYPE
    job.filename = 'fake.gbk'
    job.hmmdetection_strictness = "loose"
    job.asf = True
    job.clusterhmmer = True
    job.pfam2go = True
    job.tigrfam = True
    job.clusterblast = True
    job.knownclusterblast = True
    job.cc_mibig = True
    job.genefinding_tool = 'none'
    job.rre = True
    job.rre_minlength = 5
    job.rre_cutoff = 7
    job.sideloads = ["sideload1.json", "sideload2.json"]
    job.sideload_simple = "EXMPL_01234:2345-4567"
    job.ncbi_context = True
    job.subclusters = True

    # legacy parameters that stopped doing anything
    job.cassis = True  # This should have no effect, make sure it doesn't
    job.minimal = True  # ditto
    job.smcog_trees = True  # ditto
    job.subclusterblast = True  # ditto

    expected = COMMON_EXPECTED_ARGS + [
        '--asf',
        '--hmmdetection-strictness', 'loose',
        '--clusterhmmer',
        '--pfam2go',
        '--tigrfam',
        '--cb-general',
        '--cb-knownclusters',
        '--subclusters',
        '--cc-mibig',
        '--genefinding-tool', 'none',
        '--rre',
        '--rre-minlength', '5',
        '--rre-cutoff', '7',
        '--sideload', '/input/sideload1.json,/input/sideload2.json',
        '--sideload-simple', 'EXMPL_01234:2345-4567',
        '--html-ncbi-context'
    ]

    cmdline = create_commandline(job, conf)
    assert cmdline == expected


def test_valid_jobtype(conf, db):

    for jobtype in VALID_JOBTYPES:
        job = Job(db, 'bacteria-fake')
        job.jobtype = jobtype
        job.filename = "fake.gbk"

        cmdline = create_commandline(job, conf)
        assert cmdline == COMMON_EXPECTED_ARGS[::] + ["--genefinding-tool", "none"]

    for jobtype in ["antismash5", "bob"]:
        job = Job(db, 'bacteria-fake')
        job.jobtype = jobtype
        job.filename = "fake.gbk"

        with pytest.raises(InvalidJobType):
            create_commandline(job, conf)
