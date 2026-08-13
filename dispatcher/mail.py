"""Handle email sending"""
import aiosmtplib
import asyncio
from email.mime.text import MIMEText
from email.utils import formatdate

from aiostandalone import StandaloneApplication
from antismash_models import AsyncJob as Job

from dispatcher.messages import (
    message_template,
    success_template,
    failure_template,
    error_message_template
)
from .version import version_sync


class EmailConfig:
    """Class collection all email-related configuration"""
    __slots__ = (
        'authenticate',
        'base_url',
        'enabled',
        'encrypt',
        'error',
        'host',
        'password',
        'sender',
        'support',
        'tool',
        'user',
    )

    def __init__(self, **kwargs):
        for entry in EmailConfig.__slots__:
            if entry in ('enabled', 'authenticate'):
                self.__setattr__(entry, kwargs.get(entry, False))
                continue
            self.__setattr__(entry, kwargs.get(entry, None))

    @property
    def version(self):
        return version_sync()

    @classmethod
    def from_env(cls, env):
        """Create an EmailConfig from an Env object"""
        kwargs = dict(tool=env('ASD_TOOL_NAME'), base_url=env('ASD_BASE_URL'))

        if env('ASD_EMAIL_HOST') and env('ASD_EMAIL_FROM') and env('ASD_EMAIL_ERROR'):
            kwargs['enabled'] = True
            kwargs['host'] = env('ASD_EMAIL_HOST')
            kwargs['sender'] = env('ASD_EMAIL_FROM')
            kwargs['error'] = env('ASD_EMAIL_ERROR')
            if env('ASD_EMAIL_SUPPORT'):
                kwargs['support'] = env('ASD_EMAIL_SUPPORT')
            else:
                kwargs['support'] = env('ASD_EMAIL_ERROR')

        if env('ASD_EMAIL_USER') and env('ASD_EMAIL_PASSWORD'):
            kwargs['authenticate'] = True
            kwargs['user'] = env('ASD_EMAIL_USER')
            kwargs['password'] = env('ASD_EMAIL_PASSWORD')

        if env('ASD_EMAIL_ENCRYPT'):
            option = env('ASD_EMAIL_ENCRYPT').lower()
            if option not in ('tls', 'starttls', 'no'):
                raise ValueError("Invalid ASD_EMAIL_ENCRYPT option: {}. Valid: 'tls', 'starttls', or 'no'".format(option))
            kwargs['encrypt'] = option

        return cls(**kwargs)


async def init_mail(app: StandaloneApplication):
    """"Set up the smtp class"""
    conf = app['mail_conf']
    if not conf.enabled:
        app.logger.debug("mails not configured")
        app['smtp'] = None
        return

    port = 587

    if conf.encrypt == 'tls':
        port = 465

    smtp = aiosmtplib.SMTP(
        hostname=conf.host,
        port=port,
        use_tls=(conf.encrypt == 'tls'),
        start_tls=(conf.encrypt == 'starttls'),
    )
    app['smtp'] = smtp


async def close_mail(app: StandaloneApplication):
    """Close the connection"""
    smtp = app['smtp']
    if not smtp:
        return

    if not smtp.is_connected:
        return

    await smtp.quit()


async def send_job_mail(app: StandaloneApplication, job: Job, errors: list[str]):
    """Send a 'your job finished' mail"""
    if not job.email:
        app.logger.debug('no email configured')
        return

    mail_conf = app['mail_conf']
    if not mail_conf.enabled:
        app.logger.debug("Not sending emails, no mail server configured")
        return

    if job.state == 'done':
        action_string = success_template.format(j=job, c=mail_conf)
    else:
        action_string = failure_template.format(c=mail_conf, errors="\n".join(errors))

    message_text = message_template.format(j=job, c=mail_conf, action_string=action_string)

    message = MIMEText(message_text)
    message['From'] = mail_conf.sender
    message['To'] = job.email
    message['Subject'] = "Your {c.tool} job {j.job_id} finished.".format(j=job, c=mail_conf)
    message['Date'] = formatdate()

    await _send_mail(app, message)


async def send_error_mail(
    app: StandaloneApplication,
    job: Job,
    warnings: list[str],
    errors: list[str],
    backtrace: list[str],
    status:str,
):
    """Send an error report to make debugging easier"""
    mail_conf = app['mail_conf']
    if not mail_conf.enabled:
        app.logger.debug("Not sending error emails, no mail server configured")
        return

    message_text = error_message_template.format(j=job, c=mail_conf, errors='\n'.join(errors),
                                                 warnings='\n'.join(warnings),
                                                 backtrace='\n'.join(backtrace),
                                                 status=status)
    message = MIMEText(message_text)
    message['From'] = mail_conf.sender
    message['To'] = mail_conf.error
    message['Subject'] = f"[{job.jobtype}] {mail_conf.tool} job {job.job_id} failed."
    message['Date'] = formatdate()

    await _send_mail(app, message)


async def _send_mail(app: StandaloneApplication, message: MIMEText):
    """Send a MIMEText message using an existing SMTP object"""
    conf = app['mail_conf']
    smtp = app['smtp']

    tries = 0
    while tries < 5:
        try:

            await smtp.connect()

            if conf.authenticate:
                await smtp.login(conf.user, conf.password)

            await smtp.send_message(message)

            await smtp.quit()
            break
        except aiosmtplib.errors.SMTPConnectError:
            tries += 1
            await asyncio.sleep(30)
        except aiosmtplib.errors.SMTPRecipientsRefused:
            await smtp.quit()
            break
