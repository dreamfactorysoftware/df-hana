This code is currently in beta testing and is not ready for support yet.  Will update when it is release candidate ready. __Install at your own risk__.

# df-hana
DreamFactory SAP HANA Database Service

This is a service library for the DreamFactory platform containing a SQL database service and resources.
This is an add on to the DreamFactory Core library and requires the [df-core repository] (http://github.com/dreamfactorysoftware/df-core).

This code is governed by a commercial license. To use it, you must follow the [terms of use](http://dreamfactory.com/termsofuse), refer to the LICENSE file.

# Turning off all scripting
With `DF_SCRIPTING_DISABLE=all` (or `true`, `1`, `yes`, `on`), an SAP HANA service uses the installed ODBC driver: a driver
path (`odbc_driver`, or `driver_path` in the options) must be the driver in `HANA_SERVER_ODBC_DRIVER_PATH`, the
standard SAP HANA client driver `/usr/sap/hdbclient/libodbcHDB.so`, or the name of a driver registered with the
ODBC driver manager. Host,
port, database, username and password must not contain `;`, `{`, `}` or line breaks. Both are checked when the
configuration is saved and when the service connects, and answer 503. With the setting unset, or naming only some
engines, the service works as before.

# SAP HANA ODBC Driver installation
In order to use the connector, you must install SAP HANA ODBC Driver. It is already pre-installed for Docker and Linux installations since DreamFactory v7.1.0, but manual installation is required for the Windows Servers:
[SAP HANA Clien installation](https://developers.sap.com/tutorials/hana-clients-install.html)
