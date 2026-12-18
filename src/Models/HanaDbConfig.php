<?php
namespace DreamFactory\Core\Hana\Models;

use DreamFactory\Core\Hana\Database\Connectors\HanaConnector;
use DreamFactory\Core\SqlDb\Models\SqlDbConfig;

/**
 * HanaDbConfig
 *
 */
class HanaDbConfig extends SqlDbConfig
{
    public static function getDriverName()
    {
        return 'odbc';
    }

    public static function getDefaultPort()
    {
        return 39015;
    }

    protected function getConnectionFields()
    {
        $fields = parent::getConnectionFields();

        return array_merge($fields, ['odbc_driver']);
    }

    public function validate($data, $throwException = true)
    {
        $config = ['options' => (array)$this->getAttribute('options')];
        foreach ($this->getConnectionFields() as $field) {
            $config[$field] = $this->getAttributeFromArray($field);
        }
        HanaConnector::checkConfig($config, true);
        HanaConnector::checkDriverPath($config['options']['driver_path'] ?? null);

        return parent::validate($data, $throwException);
    }

    public static function getDefaultConnectionInfo()
    {
        $defaults = parent::getDefaultConnectionInfo();
        $defaults[] = [
            'name'        => 'odbc_driver',
            'label'       => 'ODBC Driver',
            'type'        => 'string',
            'description' => 'Optional ODBC driver name or path, defaults to /usr/sap/hdbclient/libodbcHDB.so.'
        ];

        return $defaults;
    }
}