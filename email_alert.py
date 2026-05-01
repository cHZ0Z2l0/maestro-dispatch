import argparse
import smtplib
import python_utility
import configparser
import os
import sys
import traceback
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.base import MIMEBase
from email import encoders

logfile = 'last_rev_certs.log'
logPrefix = '[EA] '

def log(message):
    python_utility.log_message(logPrefix + message, logfile)

def notify_on_email_error(_config, _message):
    
    sender_email = 'no-reply-error@your-company.com'
    recipient = _config['environment']['email_cim']
    # Create message container
    msg = MIMEMultipart()
    msg['From'] = sender_email
    msg['To'] = recipient
    msg['Subject'] = "CertMan: Error sending email"
    
    # Add message body
    msg.attach(MIMEText(_message, 'html'))
    
    server.sendmail(sender_email, recipient, msg.as_string())

if __name__ == '__main__':
    
    log("start of email_alert.py [EA]")
    
    # Create argument parser
    parser = argparse.ArgumentParser(description='Process some arguments.')
    
    # Add arguments
    parser.add_argument('-email_to', required=True, help='email address of recipient')
    parser.add_argument('-message', required=True, help='the body of the email')
    # Add arguments
    parser.add_argument('-attachment', help='directory and file name argument')
    parser.add_argument('-subject', help='email subject line (optional)')
    parser.add_argument('-config', help='config to use')
    
    args = parser.parse_args()
    
    email_to = args.email_to
    message = args.message
    attachment = args.attachment
    subject = args.subject
    config = args.config
    
    # Read configuration from config.ini
    log("read config from config.json")
    if config:
        config = python_utility.load_config(config)
    else:
        config = python_utility.load_config('maestro_config')
    
    if not config['environment']['broadcast']:
        log("Broadcast disabled in config; exiting email alert")
        sys.exit(0)
    
    # Get the current environment from the configuration
    log("get the current env from config file")
    current_environment = config['environment']['current']
    smtp_server = config[f'{current_environment}_email']['smtp_server']

    # Send email    
    sender_email = config[f'{current_environment}_email']['sender']
    receiver_email = email_to.split(';')
    
    # Use provided subject or default
    if subject:
        subject_line = subject
    else:
        subject_line = "Dispatch Maestro"
    
    log(f"smtp_server: {smtp_server}")
    log(f"receiver_email: {receiver_email}")
    log(f"subject: {subject_line}")
    
    if current_environment.lower() != 'prod':
        receiver_email = config['dev_email']['receiver'].split(';')
        log(f"non-prod environment detected. do not broadcast. email only to {receiver_email}")

    # Create message container
    msg = MIMEMultipart()
    msg['From'] = sender_email
    msg['To'] = ', '.join(receiver_email)
    msg['Subject'] = subject_line
    
    # Add message body
    msg.attach(MIMEText(message, 'html'))
    
    if attachment is not None:
        log("prepare attachment file")
        file_name = os.path.basename(attachment)
        attachment_part = open(attachment, "rb")
        
        #add attachment
        part = MIMEBase('application', 'octet-stream')
        part.set_payload((attachment_part).read())
        encoders.encode_base64(part)
        part.add_header('Content-Disposition', "attachment; filename= %s" % file_name)
        
        log("attach file to email")
        msg.attach(part)
    
    
    message_print = message.encode('utf-8')
    print(message_print)
    
    # Connect to SMTP server and send email
    log("connect to smtp server and send email")
    with smtplib.SMTP(smtp_server, timeout=30) as server:
        try:
            #server.starttls()
            #server.login(sender_email, "password") #don't need this as we can send email without authenticating
            server.sendmail(sender_email, receiver_email, msg.as_string())
            print("Email sent successfully")
        except Exception as e:
            log(f"An unexpected ERROR occurred:")
            log(f"Type: {type(e)}")
            log(f"Message: {e}")
            log(f"Arguments: {e.args}")
            log(f"Traceback:\n{traceback.format_exc()}")
            
            msg_body = f"Message: {e} \r\n Traceback: \r\n {traceback.format_exc()} \r\n Trying to send to:{receiver_email}"
            traceback.print_exc()
            notify_on_email_error(config, msg_body)
            sys.exit(1) 
        
    log("end of email_alert_poi.py")
