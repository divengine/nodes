<?php

namespace divengine\nodes\tests\crud;

use PHPUnit\Framework\TestCase;
use divengine\nodes;

class Employee
{
    public string $name = '';
    public ?string $company = null;
}

class IntegrityTest extends TestCase
{
    public nodes $db;
    public string $root;

    public function setUp(): void
    {
        $this->root = DATABASE_PATH . '/integrity';
        $this->db = new nodes($this->root . '/contacts'); // loads Nodes, and DIV_NODES_ROOT with it
        self::removeTree(DIV_NODES_ROOT . $this->root);
        $this->db->addSchema($this->root . '/contacts');
        $this->db->addSchema($this->root . '/companies');
    }

    public function tearDown(): void
    {
        unset($this->db);
        self::removeTree(DIV_NODES_ROOT . $this->root);
    }

    private static function removeTree(string $path): void
    {
        if (!is_dir($path)) {
            return;
        }
        foreach (scandir($path) as $entry) {
            if ($entry === '.' || $entry === '..') {
                continue;
            }
            is_dir("$path/$entry") ? self::removeTree("$path/$entry") : unlink("$path/$entry");
        }
        rmdir($path);
    }

    private function companies(bool $deleteCascade): void
    {
        $this->db->addNode(['name' => 'Acme'], 'acme', $this->root . '/companies');
        $this->db->addNode(['name' => 'Globex'], 'globex', $this->root . '/companies');
        $this->db->addReference([
            'schema' => $this->root . '/contacts',
            'property' => 'company',
            'foreign_schema' => $this->root . '/companies',
            'delete_cascade' => $deleteCascade,
        ]);
    }

    public function testDeletingWithoutCascadeLeavesTheReferenceNull()
    {
        $this->companies(false);
        $this->db->addNode(['name' => 'Ana', 'company' => 'globex'], 'ana');
        $this->db->addNode(['name' => 'Peter', 'company' => 'acme'], 'peter');

        $this->db->delNode('globex', $this->root . '/companies');

        $this->assertSame(['name' => 'Ana', 'company' => null], $this->db->getNode('ana'));
        $this->assertSame('acme', $this->db->getNode('peter')['company']);
    }

    public function testCascadesFollowObjectNodes()
    {
        $this->companies(false);
        $ana = new Employee();
        $ana->name = 'Ana';
        $ana->company = 'acme';
        $this->db->addNode($ana, 'ana');

        $this->db->renameNode('acme', 'acme-inc', $this->root . '/companies');
        $this->assertSame('acme-inc', $this->db->getNode('ana')->company);

        $this->db->delNode('acme-inc', $this->root . '/companies');
        $this->assertNull($this->db->getNode('ana')->company);
    }

    public function testDeletingWithCascadeDeletesObjectNodes()
    {
        $this->companies(true);
        $ana = new Employee();
        $ana->company = 'acme';
        $this->db->addNode($ana, 'ana');

        $this->db->delNode('acme', $this->root . '/companies');
        $this->assertFalse($this->db->existsNode('ana'));
    }

    public function testTriggersAreNotRunForNodesOwnNodes()
    {
        $seen = [];
        $this->db->addTrigger(DIV_NODES_TRIGGER_BEFORE_ADD, function ($node, $id, $schema) use (&$seen) {
            $seen[] = $id;
            return isset($node['name']) ? $node : DIV_NODES_ROLLBACK_TRANSACTION;
        });
        $this->db->addTrigger(DIV_NODES_TRIGGER_BEFORE_SET, function ($node, $id) use (&$seen) {
            $seen[] = $id;
            return $node;
        });
        $this->db->addIndexer('names', function ($node) {
            return $node['name'];
        });

        $this->db->addNode(['name' => 'Ana', 'age' => 31], 'ana');
        $this->db->addNode(['name' => 'Peter', 'age' => 25], 'peter');
        $this->db->addOrder(31, 'ana', 'age');
        $this->db->addOrder(25, 'peter', 'age');

        $this->assertSame(['ana', 'peter'], $seen);
        $this->assertSame(2, $this->db->getStats()['count']);
        $this->assertSame(['ana'], array_column($this->db->search('ana'), 'id'));

        $walked = [];
        $this->db->foreachOrder(function ($entry) use (&$walked) {
            $walked[] = $entry['id'];
        }, 'age');
        $this->assertSame(['peter', 'ana'], $walked);
    }

    public function testAnOrderKeepsItsValuesInOrder()
    {
        foreach (['a' => 10, 'b' => 50, 'c' => 30, 'd' => 5, 'e' => 40, 'f' => 60] as $id => $value) {
            $this->db->addNode(['v' => $value], $id);
            $this->db->addOrder($value, $id, 'v');
        }

        $walked = [];
        $this->db->foreachOrder(function ($entry) use (&$walked) {
            $walked[] = $entry['value'];
        }, 'v');

        $this->assertSame([5, 10, 30, 40, 50, 60], $walked);

        $walked = [];
        $this->db->foreachOrder(function ($entry) use (&$walked) {
            $walked[] = $entry['value'];
        }, 'v', 1, 3);
        $this->assertSame([10, 30, 40], $walked);

        $walked = [];
        $this->db->foreachOrder(function ($entry) use (&$walked) {
            $walked[] = $entry['value'];
        }, 'v', 0, 2, false);
        $this->assertSame([60, 50], $walked);
    }

    public function testAnIndexerWritesTheIndexItNames()
    {
        $tags = $this->root . '/contacts/.tags';
        $this->db->addIndexer('tags', function ($node) {
            return implode(' ', $node['tags']);
        }, null, $tags, true);

        $this->db->addNode(['name' => 'Ana', 'tags' => ['sales']], 'ana');

        $this->assertSame(['ana'], array_column($this->db->search('sales', $tags), 'id'));
        $this->assertSame([], $this->db->search('sal', $tags)); // whole words
        $this->assertSame([], $this->db->search('sales'));      // not in the default index
    }

    public function testAWhereWithoutALimitWarnsNothing()
    {
        $this->db->addNode(['name' => 'Ana', 'age' => 31], 'ana');
        $this->db->addNode(['name' => 'Luis', 'age' => 17], 'luis');

        $this->assertSame(['ana'], $this->db->getNodes(['where' => '{age} >= 18'], null, true));
    }
}
