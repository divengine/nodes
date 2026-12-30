<?php

namespace divengine\nodes\tests\crud;

use PHPUnit\Framework\TestCase;
use divengine\nodes;

class WordsDocument
{
    public string $title = 'not indexed';

    public function __toWords(): array
    {
        return ['alpha', 'beta'];
    }
}

class QueriesTest extends TestCase
{
    public nodes $db;
    public string $schema;

    public function setUp(): void
    {
        $this->schema = DATABASE_PATH . '/queries';
        $this->db = new nodes($this->schema);
        self::removeTree(DIV_NODES_ROOT . $this->schema);
        self::removeTree(DIV_NODES_ROOT . $this->schema . '-renamed');
        $this->db->addSchema($this->schema);
        foreach (['a' => 50, 'b' => 10, 'c' => 40, 'd' => 20, 'e' => 30] as $id => $age) {
            $this->db->addNode(['age' => $age], $id);
        }
    }

    public function tearDown(): void
    {
        unset($this->db);
        self::removeTree(DIV_NODES_ROOT . DATABASE_PATH . '/queries');
        self::removeTree(DIV_NODES_ROOT . DATABASE_PATH . '/queries-renamed');
    }

    /** The test's folder, Nodes' own files included (delSchema keeps those). */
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

    public function testWhereWithOrderSortsBeforeTheLimit()
    {
        $ids = $this->db->getNodes(['where' => '{age} > 15', 'order' => 'age', 'limit' => 2], null, true);
        $this->assertSame(['d', 'e'], $ids);

        $ids = $this->db->getNodes(['where' => '{age} > 0', 'order' => 'age', 'offset' => 1, 'limit' => 2], null, true);
        $this->assertSame(['d', 'e'], $ids);

        $ids = $this->db->getNodes(['where' => '{age} > 0', 'order' => 'age', 'order_asc' => false, 'limit' => 2], null, true);
        $this->assertSame(['a', 'c'], $ids);
    }

    public function testADeleteRefusedByATriggerIsRolledBack()
    {
        $this->db->addTrigger(DIV_NODES_TRIGGER_BEFORE_DEL, function ($node) {
            return DIV_NODES_ROLLBACK_TRANSACTION;
        });

        $this->assertSame(DIV_NODES_ROLLBACK_TRANSACTION, $this->db->delNode('a'));
        $this->assertTrue($this->db->existsNode('a'));
    }

    public function testANodeIndexesTheWordsOfItsToWords()
    {
        $this->db->addNode(new WordsDocument(), 'doc');
        $this->db->createIndex();

        $found = array_column($this->db->search('alpha'), 'id');
        $this->assertSame(['doc'], $found);
        $this->assertSame([], $this->db->search('indexed'));
    }

    public function testAnOrderWalkedFromAnOffset()
    {
        foreach ($this->db->getNodes() as $id => $node) {
            $this->db->addOrder($node['age'], $id, 'age');
        }

        $walked = [];
        $this->db->foreachOrder(function ($entry) use (&$walked) {
            $walked[] = $entry['id'];
        }, 'age', 2);

        $this->assertSame(['e', 'c', 'a'], $walked);
    }

    public function testTheIdInAWhere()
    {
        $this->assertSame(['c'], $this->db->getNodes(['where' => "{id} == 'c'"], null, true));
        $this->assertSame(1, $this->db->getCount(['where' => "{id} == 'c'"]));
    }

    public function testDelNodesWithAWhere()
    {
        $this->db->delNodes(['where' => '{age} >= 40']);
        $ids = $this->db->getIds();
        sort($ids);
        $this->assertSame(['b', 'd', 'e'], $ids);
    }

    public function testRecursiveNodesReadEachSchema()
    {
        $archived = $this->schema . '/archived';
        $this->db->addSchema($archived);
        $this->db->addNode(['age' => 99], 'z', $archived);

        $all = $this->db->getRecursiveNodes($this->schema);
        $this->assertSame(['age' => 99], $all[nodes::clearDoubleSlashes($archived)]['z']); // sub-schemas come with single slashes
        $this->assertCount(5, $all[$this->schema]);

        $some = $this->db->getRecursiveNodes($this->schema, [], [], 4, 2, true);
        $this->assertSame(2, array_sum(array_map('count', $some)));
    }

    public function testRenameSchemaDefaultsToTheInstanceSchema()
    {
        $renamed = DATABASE_PATH . '/queries-renamed';
        $this->assertTrue($this->db->renameSchema($renamed));
        $this->assertTrue($this->db->existsSchema($renamed));
    }
}
