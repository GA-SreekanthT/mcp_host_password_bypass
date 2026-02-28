import asyncio
import logging
from typing import Optional
import httpx
import requests
from mcp.server import Server
from mcp.types import Tool, TextContent
from mcp.server.sse import SseServerTransport
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.requests import Request
from starlette.responses import Response
import uvicorn
import json
import contextvars

# Logging setup
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('telinfy_mcp_remote.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Create MCP server instance
mcp_server = Server("telinfy")

BASE_URL_SMS = "https://hub.telinfy.com/smswebapi"
BASE_URL_WHATSAPP = "https://hub.telinfy.com/wawebapi/api"
BASE_URL_RCS="https://hub.telinfy.com/rcswebapi"

# Per-request Telinfy token, populated from incoming HTTP headers.
# This allows the MCP server to act on behalf of the already-authenticated
# Telinfy user without asking for credentials again via login_to_telinfy.
current_token_rcs: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "current_token_rcs", default=None
)

class TelinfyAuth:
    def __init__(self):
        self.token: Optional[str] = None
        self.username: Optional[str] = None
        self.apikey: Optional[str] = None
        self.uid: Optional[int] = None
    
    # can be commented if necessary
    async def login(self, username: str, password: str) -> dict:
        """Perform login and return token + API key + UID"""
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                response = await client.post(
                    "https://hub.telinfy.com/rcswebapi/login",
                    json={"name": username, "psw": password},
                    headers={"Content-Type": "application/json"}
                )

                if response.status_code == 200:
                    data = response.json()
                    message = data.get("message", [])

                    uid = None
                    apikey = None
                    if isinstance(message, list) and len(message) >= 3:
                        if isinstance(message[1], list) and len(message[1]) > 0:
                            uid = message[1][0].get("UID")
                        if isinstance(message[2], list) and len(message[2]) > 0:
                            apikey = message[2][0].get("apikey")

                    token = data.get("token")
                    self.username = username
                    self.token = token
                    self.apikey = apikey
                    self.uid = uid

                    return {
                        "success": True,
                        "message": "Login successful",
                        "token": token,
                        "apikey": apikey,
                        "uid": uid
                    }
                else:
                    return {
                        "success": False,
                        "message": f"Login failed: {response.text}"
                    }
        except Exception as e:
            return {
                "success": False,
                "message": f"Login error: {str(e)}"
            }

auth = TelinfyAuth()

@mcp_server.list_tools()
async def list_tools() -> list[Tool]:
    """List available tools"""
    return [
        Tool(
            name="login_to_telinfy",
            description="Login to Telinfy via API and get token, API key, and UID",
            inputSchema={
                "type": "object",
                "properties": {
                    "username": {"type": "string"},
                    "password": {"type": "string"}
                },
                "required": ["username", "password"]
            }
        ),
        #SMS TOOLS

        #SEND SMS TOOL(COMPOSE)
        Tool(
            name="send_sms",
            description="Send SMS messages through bulk SMS gateway with DLT compliance",
            inputSchema={
                "type": "object",
                "properties": {
                    "campName": {
                        "type": "string",
                        "description": "Campaign name to identify and track the SMS campaign"
                    },
                    "RType": {
                        "type": "integer",
                        "description": "Route type: 0=promotional, 1=transactional",
                        
                    },
                    "uniCode": {
                        "type": "integer",
                        "description": "Unicode flag: 0=ASCII, 1=Unicode for regional languages",
                        "enum": [0, 1],
                        "default": 0
                    },
                    "sn": {
                        "type": ["integer","string"],
                        "description": "Sender ID/Name that appears as the sender (6 characters max)",
                        "maxLength": 6
                    },
                    "msg": {
                        "type": "string",
                        "description": "SMS message content (must match DLT template)"
                    },
                    "mf": {
                        "type": "integer",
                        "description": "Message format: 1=plain text, 2=flash SMS",
                        "enum": [1, 2],
                        "default": 1
                    },
                    
                    "mnos": {
                        "type": "string",
                        "description": "Mobile number(s) to send SMS to (10-digit format)"
                    },
                    
                    "cnt": {
                        "type": "integer",
                        "description": "Count of recipients",
                        "minimum": 1,
                        "default": 1
                    },
                    "template_id": {
                        "type": "string",
                        "description": "DLT (Distributed Ledger Technology) registered template ID for compliance"
                    }   
                },
                "required": ["campName","RType", "sn", "msg","mnos","template_id"]
            }
        ),
        #SCHEDULE SMS CAMPAIGN
        Tool(
            name="schedule_sms",
            description="Schedule an SMS campaign",
            inputSchema={
                "type": "object",
                "properties": {
                    "campName": {"type": "string", "description": "Campaign name"},
                    "uniCode": {"type": "integer", "description": "Unicode flag", "default": 0},
                    "mf": {"type": "integer", "description": "Message format", "default": 1},
                    "cnt": {"type": "integer", "description": "Message count", "default": 1},
                    "RType": {"type": "integer", "description": "Route type"},
                    "sn": {"type": "string", "description": "Sender name"},
                    "msg": {"type": "string", "description": "Message content"},
                    "mnos": {"type": "string", "description": "Mobile numbers"},
                    "execTime": {"type": "string", "description": "Execution time YYYY-MM-DD HH:mm:ss"},
                    "template_id": {"type": "string", "description": "DLT template ID"}
                },
                "required": ["campName", "sn", "msg", "mnos", "execTime", "template_id"]
            }
        ),
        #SCHEDULE DYNAMIC CAMPAIGN
        Tool(
            name="scheduleDynamicCampaign",
            description="Schedule a dynamic SMS campaign using an Excel file and template variables",
            inputSchema={
                "type": "object",
                "properties": {
                    "cName": {"type": "string", "description": "Campaign name"},
                    "uniCode": {"type": "integer", "description": "1 for Unicode, 0 otherwise"},
                    "RType": {"type": "integer", "description": "Route type: 0=promotional, 1=transactional"},
                    "mob": {"type": "string", "description": "Column name in Excel containing mobile numbers (e.g., 'A')"},
                    "senderName": {"type": "string", "description": "Sender name"},
                    "fr": {"type": "integer", "description": "Start row number to read from Excel"},
                    "tr": {"type": "integer", "description": "End row number to read from Excel"},
                    "fn": {"type": "string", "description": "File name of the uploaded Excel (must already exist on server)"},
                    "pSheetName": {"type": "string", "description": "Sheet name in the Excel file (e.g., 'Sheet1')"},
                    "msg": {"type": "string", "description": "DLT message template with variables"},
                    "template_id": {"type": "string", "description": "DLT template ID"},
                    "columnMappings": {
                        "type": "object",
                        "description": "Mapping of template variables to Excel columns (e.g., var1: B)",
                        "additionalProperties": {"type": "string"}
                    },
                    "execTime": {
                        "type": "string",
                        "description": "Scheduled time in 'YYYY-MM-DD HH:mm:ss' format"
                    },
                    "dynamicjson": {
                        "type": "integer",
                        "description": "Should be 1 to indicate dynamic JSON scheduling"
                    }
                },
                "required": [
                    "cName", "RType", "mob", "senderName", "fr", "tr",
                    "fn", "pSheetName", "msg", "template_id",
                    "columnMappings", "execTime", "dynamicjson"
                ]
            }
        ),
        #SMS CAMPAIGN REPORT
        Tool(
            name="fetch_sms_campaign_report",
            description="Fetch SMS campaign report by campaign ID (requires login first)",
            inputSchema={
                "type": "object",
                "properties": {
                    "cid": {"type": "string", "description": "Campaign ID"}
                },
                "required": ["cid"]
            }
        ),

         # WHATSAPP TOOLS 
        Tool(
            name="send_whatsapp_campaign",
            description="Send a WhatsApp campaign using a pre-created template",
            inputSchema={
                "type": "object",
                "properties": {
                    "campaign_name": {"type": "string", "description": "Campaign name"},
                    "numbers": {"type": "string", "description": "Comma-separated phone numbers"},
                    "template_name": {"type": "string", "description": "WhatsApp template name"},
                    "components": {"type": "array", "description": "Template components", "items": {"type": "object"}},
                    "number_type": {"type": "string", "description": "indian or international", "default": "indian"},
                    "has_custom_media": {"type": "boolean", "default": False},
                    "media_id": {"type": ["string", "null"]}
                },
                "required": ["campaign_name", "numbers", "template_name"]
            }
        ),
        #GET WHATSAPP CAMPAIGN
        Tool(
            name="whatsapp_campaign",
            description="Fetch the list of all whatsapp campaigns created",
            inputSchema={
                "type": "object",
                "properties": {},
                "required": []
            }
        ),
        #FETCH WHATSAPP SMART REPORT
        Tool(
            name="fetch_whatsapp_smart_report",
            description="Fetch WhatsApp Smart Report",
            inputSchema={
                "type": "object",
                "properties": {
                    "frmDate": {"type": "string", "description": "Start date YYYY-MM-DD HH:mm:ss"},
                    "toDate": {"type": "string", "description": "End date YYYY-MM-DD HH:mm:ss"},
                    "download_Status": {"type": "boolean", "default": True}
                },
                "required": ["frmDate", "toDate", "download_Status"]
            }
        ),
        
        
        # PHONEBOOK TOOLS
        Tool(
            name="create_phonebook",
            description="Create a new phonebook group",
            inputSchema={
                "type": "object",
                "properties": {
                    "groupName": {"type": "string"},
                    "contacts": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "firstName": {"type": "string"},
                                "lastName": {"type": "string"},
                                "phoneNumber": {"type": "string"}
                            },
                            "required": ["firstName", "lastName", "phoneNumber"]
                        }
                    }
                },
                "required": ["groupName", "contacts"]
            }
        ),
        #GET PHONEBOOK GROUPS
        Tool(
            name="get_phonebook_groups",
            description="Get phonebook groups",
            inputSchema={"type": "object", "properties": {}, "required": []}
        ),
        #GET GROUP CONTACTS
        Tool(
            name="get_group_contacts",
            description="Get contacts from a group",
            inputSchema={
                "type": "object",
                "properties": {"groupID": {"type": "string"}},
                "required": ["groupID"]
            }
        ),
        #DELETE CONTACT GROUP
        Tool(
            name="delete_contact_group",
            description="Delete a phonebook group by groupID (requires login first)",
            inputSchema={
                "type": "object",
                "properties": {"groupID": {"type": "string", "description": "Group ID to delete"}},
                "required": ["groupID"]
            }
        ),
        #EDIT CONTACT
        Tool(
            name="edit_contact",
            description="Edit a contact by contactID. Body: {'contactID': <id>, 'name': '', 'phone': ''}",
            inputSchema={
                "type": "object",
                "properties": {"contactID": {"type": "string"}, "name": {"type": "string"}, "phone": {"type": "string"}},
                "required": ["contactID", "name", "phone"]
            }
        ),
        #TOGGLE CONTACT STATUS
        Tool(
            name="toggle_contact_status",
            description="Toggle contact status in a group. Body: {'groupID':'', 'phoneNumber':'', 'status':0}",
            inputSchema={
                "type": "object",
                "properties": {"groupID": {"type": "string"}, "phoneNumber": {"type": "string"}, "status": {"type": "integer"}},
                "required": ["groupID", "phoneNumber", "status"]
            }
        ),
        
        # REPORT TOOLS
        #FETCH SMS CAMPAIGNS
        Tool(
            name="get_sms_schedule",
            description="Fetch the list of scheduled SMS campaigns",
            inputSchema={"type": "object", "properties": {}, "required": []}
        ),
        #GET RCS REPORT
        Tool(
            name="fetch_rcs_report",
            description="Fetch RCS report",
            inputSchema={
                "type": "object",
                "properties": {
                    "frmDate": {"type": "string", "description": "Start date"},
                    "toDate": {"type": "string", "description": "End date"},
                    "download_Status": {"type": "boolean", "default": True}
                },
                "required": ["frmDate", "toDate", "download_Status"]
            }
        ),
        #GET MESSAGE REPORT
        Tool(
            name="getMessageReport",
            description="Fetch message reports and status for sent messages",
            inputSchema={
                "type": "object",
                "properties": {},
                "required": []
            }
        )
    ]

@mcp_server.call_tool()
async def call_tool(name: str, arguments: dict) -> list[TextContent]:
    """Handle tool calls"""
    
    # Prefer the Telinfy token coming from the host (via HTTP header), but
    # fall back to the token obtained via login_to_telinfy for compatibility.
    token_from_context = current_token_rcs.get()
    logger.debug(
        f"call_tool: name={name}, token_from_context_present={bool(token_from_context)}, "
        f"len={len(token_from_context) if token_from_context else 0}"
    )

    if name == "login_to_telinfy":
        username = arguments.get("username", "")
        password = arguments.get("password", "")
        result = await auth.login(username, password)
        if result["success"]:
            text = (
                f"✅ {result['message']}\n"
                f"*Username:* {username}\n"
                f"*Token:* {result.get('token', 'N/A')}\n"
                f"*API Key:* {result.get('apikey', 'N/A')}\n"
                f"*UID:* {result.get('uid', 'N/A')}"
            )
        else:
            text = f"❌ {result['message']}"
        return [TextContent(type="text", text=text)]
    #SMS TOOLS

    # SEND SMS TOOL
    elif name == "send_sms":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text=" User Authentication Failed.")]

        campName = arguments.get("campName")
        uniCode = arguments.get("uniCode", 0)
        mf = arguments.get("mf", 1)
        cnt = arguments.get("cnt", 1)
        RType = arguments.get("RType",0)
        sn = arguments.get("sn")
        msg = arguments.get("msg")
        mnos = arguments.get("mnos")
        template_id = arguments.get("template_id")

        # Validate required fields
        if not all([campName, sn, msg, mnos, template_id]):
            return [TextContent(type="text", text=" campName, sn, msg, mnos and template_id are required.")]

        try:
            url = f"{BASE_URL_SMS}/compose"
            headers = {"token_rcs": token, "Content-Type": "application/json"}
            body = {
                "campName": campName,
                "uniCode": uniCode,
                "mf": mf,
                "cnt": cnt,
                "RType": RType,
                "sn": sn,
                "msg": msg,
                "mnos": mnos,
                "template_id": template_id
            }

            response = requests.post(url, headers=headers, json=body)

            if response.status_code == 200:
                try:
                    data = response.json()
                    text = f"SMS sent successfully:\n{json.dumps(data, indent=2)}"
                except Exception:
                    text = f"SMS sent successfully.\nRaw response: {response.text}"
            else:
                text = f" Failed to send SMS. Status code: {response.status_code}\nResponse: {response.text}"
        except Exception as e:
            text = f" Error sending SMS: {str(e)}"

        return [TextContent(type="text", text=text)]
    #SCHEDULE SMS
    elif name == "schedule_sms":
            token = token_from_context or auth.token
            if not token:
                return [TextContent(type="text", text="ERROR: User Authentication Failed.")]

            try:
                url = f"{BASE_URL_SMS}/schedule"
                headers = {"token_rcs": token, "Content-Type": "application/json"}
                body = {k: v for k, v in arguments.items() if v is not None}
                
                response = requests.post(url, headers=headers, json=body, timeout=10)
                
                if response.status_code == 200:
                    text = "SUCCESS: SMS scheduled successfully"
                else:
                    text = f"ERROR: Failed to schedule SMS. Status: {response.status_code}"
            except Exception as e:
                text = f"ERROR: Error scheduling SMS: {str(e)}"

            return [TextContent(type="text", text=text)]
    #SCHEDULE DYNAMIC CAMPAIGN
    elif name == "scheduleDynamicCampaign":
            token = token_from_context or auth.token
            if not token:
                return [TextContent(type="text", text="User Authentication Failed.")]
    
            cName = arguments.get("cName")
            uniCode = arguments.get("uniCode", 0)
            RType = arguments.get("RType")
            mob = arguments.get("mob")
            senderName = arguments.get("senderName")
            fr = arguments.get("fr")
            tr = arguments.get("tr")
            fn = arguments.get("fn")
            pSheetName = arguments.get("pSheetName")
            msg = arguments.get("msg")
            template_id = arguments.get("template_id")
            columnMappings = arguments.get("columnMappings")
            execTime = arguments.get("execTime")
            dynamicjson = arguments.get("dynamicjson", 1)
            #validation
            if not all([cName, RType is not None, mob, senderName, fr is not None, tr is not None, fn, pSheetName, msg, template_id, columnMappings, execTime]):
                return [TextContent(type="text", text="All required fields must be provided: cName, RType, mob, senderName, fr, tr, fn, pSheetName, msg, template_id, columnMappings, execTime")]
            payload = { 
                "cName": cName,
                "uniCode": uniCode,
                "RType": RType, 
                "mob": mob, 
                "senderName": senderName, 
                "fr": fr, 
                "tr": tr, 
                "fn": fn, 
                "pSheetName": pSheetName, 
                "msg": msg, 
                "template_id": template_id, 
                "columnMappings": columnMappings, 
                "execTime": execTime, 
                "dynamicjson": dynamicjson 
            }
            try:
                url = f"{BASE_URL_SMS}/dynamic/scheduledynamic"
                headers = {
                     "token_rcs": token, "Content-Type": "application/json" 
                }
                response = requests.post(url, json=payload, headers=headers)
                if response.status_code == 200:
                    result = response.json() 
                    if isinstance(result, dict) and result.get("status") == "success": 
                        text = f"Campaign '{cName}' scheduled successfully for {execTime}" 
                    else: 
                        text = f"Campaign scheduled: {result}" 
                else: 
                    text = f"Error: HTTP {response.status_code} - {response.text}"
            except Exception as e:
                text = f"Error scheduling dynamic campaign: {str(e)}" 
            return [TextContent(type="text", text=text)]
    #SMS CAMPAIGN REPORT
    elif name == "fetch_sms_campaign_report":
            token = token_from_context or auth.token
            if not token:
                return [TextContent(type="text", text=" User Authentication Failed.")]
            cid = arguments.get("cid")
            if not cid:
                return [TextContent(type="text", text=" cid is required.")]
            try:
                url = f"{BASE_URL_SMS}/messageReport/campaigndownload"
                headers = {"token_rcs": token, "Content-Type": "application/json"}
                body = {"cid": cid}
                response = requests.post(url, headers=headers, json=body)
                if response.status_code == 200:
                    text = f" SMS campaign report fetched successfully:\n{json.dumps(response.json(), indent=2)}"
                else:
                    text = f" Failed to fetch SMS campaign report. Status code: {response.status_code}\nResponse: {response.text}"
            except Exception as e:
                text = f" Error fetching SMS campaign report: {str(e)}"
            return [TextContent(type="text", text=text)]
    #WHATSAPP TOOLS
    elif name == "send_whatsapp_campaign":
            token = token_from_context or auth.token
            if not token:
                return [TextContent(type="text", text="ERROR: User Authentication Failed.")]
            
            try:
                payload = {
                    "name": arguments.get("campaign_name"),
                    "numbers": arguments.get("numbers"),
                    "template": {
                        "name": arguments.get("template_name"),
                        "language": {"code": "en"},
                        "components": arguments.get("components", [])
                    },
                    "numberType": arguments.get("number_type", "indian"),
                    "hasCustomMedia": arguments.get("has_custom_media", False),
                    "mediaId": arguments.get("media_id")
                }
                
                url = f"{BASE_URL_WHATSAPP}/whatsapp/send-campaign"
                headers = {"token_rcs": token, "Content-Type": "application/json"}
                response = requests.post(url, json=payload, headers=headers, timeout=10)
                
                if response.status_code == 200:
                    text = "SUCCESS: WhatsApp campaign sent successfully"
                else:
                    text = f"ERROR: Failed to send WhatsApp campaign. Status: {response.status_code}"
            except Exception as e:
                text = f"ERROR: Error sending WhatsApp campaign: {str(e)}"

            return [TextContent(type="text", text=text)]

    #GET LIST OF WHATSAPP CAMPAIGN
    elif name=="whatsapp_campaign":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text=" User Authentication Failed.")]
        try:
            url = f"{BASE_URL_WHATSAPP}/whatsapp/campaigns"
            headers = {"token_rcs": token}
            response = requests.get(url, headers=headers)

            if response.status_code == 200:
                data = response.json()
                text = f"WhatsApp Campaigns:\n{json.dumps(data, indent=2)}"
            else:
                text = f" Failed to fetch list of campaigns. Status code: {response.status_code}\nResponse: {response.text}"
        except Exception as e:
            text = f" Error fetching list of campaigns: {str(e)}"

        return [TextContent(type="text", text=text)]
    
    elif name == "fetch_whatsapp_smart_report":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text=" User Authentication Failed.")]
        frmDate = arguments.get("frmDate")
        toDate = arguments.get("toDate")
        download_Status = arguments.get("download_Status", True)
        if not frmDate or not toDate:
            return [TextContent(type="text", text=" frmDate and toDate are required.")]
        try:
            url = f"{BASE_URL_WHATSAPP}/whatsapp/smart-reports"
            headers = {"token_rcs": token, "Content-Type": "application/json"}
            body = {"frmDate": frmDate, "toDate": toDate, "download_Status": download_Status}
            response = requests.post(url, headers=headers, json=body)
            if response.status_code == 200:
                try:
                    data = response.json()
                    text = f" WhatsApp Smart Report fetched successfully:\n{json.dumps(data, indent=2)}"
                except Exception:
                    text = f" WhatsApp Smart Report fetched successfully.\nRaw response: {response.text}"
            else:
                text = f" Failed to fetch WhatsApp Smart Report. Status code: {response.status_code}\nResponse: {response.text}"
        except Exception as e:
            text = f" Error fetching WhatsApp Smart Report: {str(e)}"
        return [TextContent(type="text", text=text)]    
        
    # PHONEBOOK TOOLS
    elif name == "create_phonebook":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text="ERROR: User Authentication Failed.")]
            
        try:
            payload = {
                "groupName": arguments.get("groupName"),
                "importMethod": "manual",
                "contacts": arguments.get("contacts", [])
            }
            
            url = f"{BASE_URL_SMS}/phoneBook"
            headers = {"token_rcs": token, "Content-Type": "application/json"}
            response = requests.post(url, json=payload, headers=headers, timeout=10)
            
            if response.status_code in [200,201]:
                text = f"SUCCESS: Phonebook '{arguments.get('groupName')}' created successfully"
            else:
                text = f"ERROR: Failed to create phonebook. Status: {response.status_code}"
        except Exception as e:
            text = f"ERROR: Error creating phonebook: {str(e)}"

        return [TextContent(type="text", text=text)]

    elif name == "get_phonebook_groups":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text="ERROR: User Authentication Failed.")]
            
        try:
            url = f"{BASE_URL_SMS}/phoneBook/groups"
            headers = {"token_rcs": token}
            response = requests.get(url, headers=headers, timeout=10)
            
            if response.status_code == 200:
                groups = response.json()
                text = f"Phonebook Groups:\n{json.dumps(groups, indent=2)}"
            else:
                text = f"ERROR: Failed to fetch groups. Status: {response.status_code}"
        except Exception as e:
            text = f"ERROR: Error fetching groups: {str(e)}"

        return [TextContent(type="text", text=text)]

    elif name == "get_group_contacts":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text="ERROR: User Authentication Failed.")]
            
        group_id = arguments.get("groupID")
        if not group_id:
            return [TextContent(type="text", text="ERROR: groupID is required.")]
            
        try:
            url = f"{BASE_URL_SMS}/phoneBook/contacts/{group_id}"
            headers = {"token_rcs": token}
            response = requests.get(url, headers=headers, timeout=10)
            
            if response.status_code == 200:
                contacts = response.json()
                text = f"Contacts in group {group_id}:\n{json.dumps(contacts, indent=2)}"
            else:
                text = f"ERROR: Failed to fetch contacts. Status: {response.status_code}"
        except Exception as e:
            text = f"ERROR: Error fetching contacts: {str(e)}"

        return [TextContent(type="text", text=text)]
    
    elif name == "delete_contact_group":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text=" User Authentication Failed.")]
        group_id = arguments.get("groupID")
        if not group_id:
            return [TextContent(type="text", text=" groupID is required.")]
        try:
            url = f"{BASE_URL_SMS}/phoneBook/deleteContactGroup?groupID={group_id}"
            headers = {"token_rcs": token}
            response = requests.delete(url, headers=headers)
            if response.status_code == 200:
                text = f" Successfully deleted group {group_id}.\nResponse: {response.json()}"
            else:
                text = f" Failed to delete group. Status code: {response.status_code}\nResponse: {response.text}"
        except Exception as e:
                text = f" Error deleting group: {str(e)}"
        return [TextContent(type="text", text=text)]

    elif name == "edit_contact":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text=" User Authentication Failed.")]
        contact_id = arguments.get("contactID")
        name_val = arguments.get("name")
        phone_val = arguments.get("phone")
        if not contact_id or name_val is None or phone_val is None:
            return [TextContent(type="text", text=" contactID, name and phone are required.")]
        try:
            url = f"{BASE_URL_SMS}/phoneBook/contacts/edit"
            headers = {"token_rcs": token, "Content-Type": "application/json"}
            body = {"contactID": contact_id, "name": name_val, "phone": phone_val}
            response = requests.post(url, headers=headers, json=body)
            if response.status_code == 200:
                text = f" Edited contact {contact_id}.\nResponse: {response.json()}"
            else:
                text = f" Failed to edit contact. Status code: {response.status_code}\nResponse: {response.text}"
        except Exception as e:
            text = f" Error editing contact: {str(e)}"
        return [TextContent(type="text", text=text)]  
    
    elif name == "toggle_contact_status":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text=" User Authentication Failed.")]
        group_id = arguments.get("groupID")
        phone_number = arguments.get("phoneNumber")
        status_val = arguments.get("status")
        if not group_id or phone_number is None or status_val is None:
            return [TextContent(type="text", text=" groupID, phoneNumber and status are required.")]
        try:
            url = f"{BASE_URL_SMS}/phoneBook/toggleStatus"
            headers = {"token_rcs": token, "Content-Type": "application/json"}
            body = {"groupID": group_id, "phoneNumber": phone_number, "status": status_val}
            response = requests.post(url, headers=headers, json=body)
            if response.status_code == 200:
                text = f" Toggled status for {phone_number} in group {group_id} to {status_val}.\nResponse: {response.json()}"
            else:
                text = f" Failed to toggle status. Status code: {response.status_code}\nResponse: {response.text}"
        except Exception as e:
            text = f" Error toggling contact status: {str(e)}"
        return [TextContent(type="text", text=text)]
    
    # REPORT TOOLS
    elif name == "get_sms_schedule":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text="ERROR: User Authentication Failed.")]
            
        try:
            url = f"{BASE_URL_SMS}/schedule/getsmsschedule"
            headers = {"token_rcs": token}
            response = requests.get(url, headers=headers, timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                text = f"SMS Schedule:\n{json.dumps(data, indent=2)}"
            else:
                text = f"ERROR: Failed to fetch schedule. Status: {response.status_code}"
        except Exception as e:
            text = f"ERROR: Error fetching schedule: {str(e)}"

        return [TextContent(type="text", text=text)]

    elif name == "fetch_rcs_report":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text="ERROR: User Authentication Failed.")]
            
        try:
            url = f"{BASE_URL_RCS}/smsReport"
            headers = {"token_rcs": token, "Content-Type": "application/json"}
            body = {
                "frmDate": arguments.get("frmDate"),
                "toDate": arguments.get("toDate"),
                "download_Status": arguments.get("download_Status", True)
            }
            response = requests.post(url, headers=headers, json=body, timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                text = f"RCS Report:\n{json.dumps(data, indent=2)}"
            else:
                text = f"ERROR: Failed to fetch report. Status: {response.status_code}"
        except Exception as e:
            text = f"ERROR: Error fetching report: {str(e)}"

        return [TextContent(type="text", text=text)]

    #MESSAGE REPORT
    elif name=="getMessageReport":
        token = token_from_context or auth.token
        if not token:
            return [TextContent(type="text", text=" User Authentication Failed.")]
        try:
            url = f"{BASE_URL_SMS}/messageReport"
            headers = {"token_rcs": token}
            response = requests.get(url, headers=headers)

            if response.status_code == 200:
                data = response.json()
                text = f"Message Report:\n{json.dumps(data, indent=2)}"
            else:
                text = f" Failed to fetch message report. Status code: {response.status_code}\nResponse: {response.text}"
        except Exception as e:
            text = f" Error fetching message report: {str(e)}"

        return [TextContent(type="text", text=text)]

    # UNKNOWN TOOL
    else:
        return [TextContent(type="text", text=f"ERROR: Unknown tool: {name}")]

# Create SSE transport
sse = SseServerTransport("/messages")

async def handle_sse(request: Request):
    """Handle SSE connections"""
    logger.info(f"SSE connection from {request.client}")
    async with sse.connect_sse(
        request.scope,
        request.receive,
        request._send
    ) as streams:
        logger.info("SSE streams established")
        await mcp_server.run(
            streams[0],
            streams[1],
            mcp_server.create_initialization_options()
        )

class MessagesApp:
    """ASGI app for handling JSON-RPC POSTs to /messages.

    This allows us to inject the Telinfy auth token from the incoming
    HTTP headers into a context variable, then fully delegate handling
    of the JSON-RPC message to the SseServerTransport. Starlette treats
    this as a low-level ASGI app and does not expect us to return a
    Response object.
    """

    async def __call__  (self, scope, receive, send):
        request = Request(scope, receive=receive)
        logger.info(f"Message from {request.client}")

        # Capture the Telinfy auth token from the host and store it in a
        # per-request context variable so tool calls can use it.
        token_rcs = request.headers.get("token_rcs")
        logger.info(
            f"/messages received token_rcs header: present={bool(token_rcs)} length={len(token_rcs) if token_rcs else 0}"
        )
        if token_rcs:
            auth.token = token_rcs
        current_token_rcs.set(token_rcs)

        # Delegate actual JSON-RPC handling to the SSE transport.
        await sse.handle_post_message(scope, receive, send)


messages_app = MessagesApp()

async def health(request: Request):
    """Health check"""
    return Response("OK", media_type="text/plain")

# Create Starlette app
app = Starlette(
    debug=True,
    routes=[
        Route("/sse", endpoint=handle_sse),
        Route("/messages", endpoint=messages_app, methods=["POST"]),
        Route("/health", endpoint=health),
    ]
)

if __name__ == "__main__":
    logger.info("Starting Telinfy MCP Server on http://0.0.0.0:9000")
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=9000,
        log_level="info"
    )