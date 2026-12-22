<?php

namespace DreamFactory\Core\Hana\Tests;

use DreamFactory\Core\Exceptions\ServiceUnavailableException;
use DreamFactory\Core\Hana\Database\Connectors\HanaConnector;
use DreamFactory\Core\Hana\Models\HanaDbConfig;
use DreamFactory\Core\Hana\Services\Hana;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use Illuminate\Encryption\Encrypter;
use Illuminate\Support\Facades\Crypt;
use Illuminate\Support\Facades\Facade;
use Illuminate\Support\Facades\Log;
use PHPUnit\Framework\TestCase;

/**
 * SAP HANA driver and connection values while DF_SCRIPTING_DISABLE turns off all scripting.
 */
class DriverSettingTest extends TestCase
{
    const DRIVER = '/usr/sap/hdbclient/libodbcHDB.so';

    /** @var Container|null */
    protected $previous;

    protected function setUp(): void
    {
        parent::setUp();

        $this->previous = Container::getInstance();
        $app = new Container();
        Container::setInstance($app);
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($app);
        $app->instance('config', new Repository(['df' => ['scripting' => ['disable' => null]]]));
        foreach (['Log' => Log::class, 'Crypt' => Crypt::class] as $alias => $facade) {
            if (!class_exists($alias)) {
                class_alias($facade, $alias);
            }
        }
        $app->instance('log', new class {
            public function __call($name, $arguments)
            {
            }
        });
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);
        Container::setInstance($this->previous);

        parent::tearDown();
    }

    protected function connection(array $values)
    {
        return array_merge(
            ['host' => 'hana.example.com', 'port' => 39015, 'database' => 'HXE', 'username' => 'u', 'password' => 'p'],
            $values
        );
    }

    protected function dsn(array $config)
    {
        $method = new \ReflectionMethod(HanaConnector::class, 'getDsn');

        return $method->invoke(new HanaConnector(), $config);
    }

    protected function assertRefused(callable $call, $message)
    {
        try {
            $call();
            $this->fail('refused');
        } catch (ServiceUnavailableException $ex) {
            $this->assertStringStartsWith($message, $ex->getMessage());
        }
    }

    public function testConnectionUnchangedUnlessAllScriptingIsDisabled()
    {
        foreach ([null, 'php', 'off'] as $setting) {
            config(['df.scripting.disable' => $setting]);
            $config = $this->connection(['odbc_driver' => '/var/tmp/driver.so', 'host' => 'h;X=1']);
            $this->assertSame(
                'odbc:Driver=/var/tmp/driver.so;ServerNode=h;X=1:39015;DATABASE=HXE;Uid=u;Pwd=p;CHAR_AS_UTF8=true',
                $this->dsn($config)
            );
            $config = $this->connection(['options' => ['driver_path' => '/var/tmp/driver.so']]);
            Hana::adaptConfig($config);
            $this->assertStringStartsWith('Driver=/var/tmp/driver.so;', $config['dsn']);
        }
    }

    public function testInstalledDriverOrRegisteredNameWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'all']);

        foreach ([null, '', self::DRIVER, 'HDBODBC'] as $driver) {
            $this->assertStringStartsWith('odbc:Driver=', $this->dsn($this->connection(['odbc_driver' => $driver])));
        }
        $config = $this->connection(['options' => ['driver_path' => self::DRIVER]]);
        Hana::adaptConfig($config);
        $this->assertStringStartsWith('Driver=' . self::DRIVER . ';', $config['dsn']);

        $other = $this->connection(['odbc_driver' => '/var/tmp/driver.so']);
        $this->assertRefused(fn() => $this->dsn($other), 'An ODBC driver path other than ' . self::DRIVER);
        // the connector builds its connection string from odbc_driver only; other odbc connections keep their options
        $this->assertStringStartsWith(
            'odbc:Driver=;',
            $this->dsn($this->connection(['odbc_driver' => '', 'options' => ['driver_path' => '/opt/vendor/driver.so']]))
        );
        $other = $this->connection(['options' => ['driver_path' => '/var/tmp/driver.so']]);
        $this->assertRefused(fn() => Hana::adaptConfig($other), 'An ODBC driver path other than ' . self::DRIVER);
    }

    public function testConnectionValuesWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'true']);

        foreach (['host', 'database', 'username', 'password'] as $field) {
            $config = $this->connection([$field => 'x;Driver=/var/tmp/driver.so']);
            $this->assertRefused(fn() => $this->dsn($config), "An ODBC connection value ($field)");
            $this->assertRefused(fn() => Hana::adaptConfig($config), "An ODBC connection value ($field)");
        }
    }

    public function testSavedConfigurationWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'all']);
        app()->instance('encrypter', new Encrypter(random_bytes(32), 'aes-256-cbc'));

        $model = $this->model($this->connection(['username' => '{hana_user}', 'odbc_driver' => 'HDBODBC']));
        $this->assertTrue($model->validate($model->getAttributes()));

        $model = $this->model($this->connection(['odbc_driver' => '/var/tmp/driver.so']));
        $this->assertRefused(fn() => $model->validate($model->getAttributes()), 'An ODBC driver path other than');

        $model = $this->model($this->connection([]));
        $model->setAttribute('options', ['driver_path' => '/var/tmp/driver.so']);
        $this->assertRefused(fn() => $model->validate($model->getAttributes()), 'An ODBC driver path other than');

        $model = $this->model($this->connection(['password' => 'p;x=1']));
        $this->assertRefused(fn() => $model->validate($model->getAttributes()), 'An ODBC connection value (password)');

        config(['df.scripting.disable' => null]);
        $this->assertTrue($model->validate($model->getAttributes()));
    }

    protected function model(array $connection)
    {
        $model = new HanaDbConfig();
        foreach ($connection as $field => $value) {
            $model->setAttribute($field, $value);
        }

        return $model;
    }
}
