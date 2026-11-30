"""WhatsApp integration package: a WhatsApp account reached through the operator's WAHA
server (https://waha.devlike.pro).

Importing this package registers the WhatsApp adapter with the integrations registry as a
side effect, as the Slack package does. The account is paired in ``pairing.py``; its
history sync is ``sync.py`` over the ``whatsapp_source`` dlt source
(``cognee/tasks/ingestion/connectors/whatsapp.py``).
"""

from cognee.modules.integrations.registry import use_integration
from cognee.modules.integrations.whatsapp.adapter import WhatsAppIntegration

use_integration(WhatsAppIntegration())
