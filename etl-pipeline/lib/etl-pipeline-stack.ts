import * as cdk from 'aws-cdk-lib';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import { Construct } from 'constructs';
import { RemovalPolicy, Duration, Stack, CfnParameter, CfnOutput } from 'aws-cdk-lib';
import { Bucket, IBucket, ObjectOwnership } from 'aws-cdk-lib/aws-s3';
import { Source, BucketDeployment } from 'aws-cdk-lib/aws-s3-deployment';
import { ETLInstance } from './ingestion-instance';
import { ConvertToRDFLambda } from './convert-to-rdf-lambda';
import { IngestionWorkflow } from './ingestion-workflow';
import { EtlPipelineConfigProps } from './etl-pipeline-config';
import { EmailSubscription } from 'aws-cdk-lib/aws-sns-subscriptions';


/** pipeline props including configuration */
type EtlPipelineProps = cdk.StackProps & {
  config: Readonly<EtlPipelineConfigProps>;
};

export class EtlPipelineStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: EtlPipelineProps) {
    super(scope, id, props);

    // SNS topic which will receive pipeline events
    const pipelineEventsTopic = new sns.Topic(this, 'EtlPipelineTopic', {
      displayName: 'ETL Pipeline notifications'
    });

    // optionally subscribe the provided email address to the topics
    const emailAddress = props?.config.NOTIFICATION_EMAIL || undefined;
    if (emailAddress) {
      console.log("Will create SNS subscription to topic for address " + emailAddress);
      pipelineEventsTopic.addSubscription(new EmailSubscription(emailAddress, {
        json: false
      }));
    }
    else {
      console.log("Skipping creation of SNS subscription to topic: no email address provided");
    }

    const assetBucket = new Bucket(this, 'assetBucket', {
      publicReadAccess: false,
      removalPolicy: RemovalPolicy.DESTROY,
      objectOwnership: ObjectOwnership.BUCKET_OWNER_PREFERRED,
      autoDeleteObjects: true,
    });
    
    // deploy files from ../assets into the bucket
    new BucketDeployment(this, 'assetBucketDeployment', {
      sources: [Source.asset('../assets')],
      destinationBucket: assetBucket,
      retainOnDelete: false,
      prune: false,
      include: ['ec2-instance/**'],
      exclude: ['**/node_modules/**', '**/dist/**', '**/.DS_Store', '**/.gitignore', '**/.gitkeep'],
      memoryLimit: 512,
    });
    // deploy some files from ../user-files into the bucket
    new BucketDeployment(this, 'assetBucketDeploymentUserFiles', {
      sources: [Source.asset('../user-files')],
      destinationBucket: assetBucket,
      destinationKeyPrefix: 'user-files/',
      retainOnDelete: false,
      prune: false,
      include: ['graphdb.license'],
      exclude: ['README*', '**/.gitignore', '**/.gitkeep'],
      memoryLimit: 512,
    });

    const runtimeBucket = new Bucket(this, 'runtimeBucket', {
      publicReadAccess: false,
      removalPolicy: RemovalPolicy.DESTROY,
      objectOwnership: ObjectOwnership.BUCKET_OWNER_PREFERRED,
      autoDeleteObjects: true,
    });

    // check whether to use an existing mappings bucket
    var _mappingsBucket : IBucket;
    if (props?.config.MAPPINGS_BUCKET) {
      const mappingsBucketName = props?.config.MAPPINGS_BUCKET;
      console.log(`Will use existing mappings bucket ${mappingsBucketName}`);
      const existingBucketArn = `arn:aws:s3:::${mappingsBucketName}`;
      _mappingsBucket = Bucket.fromBucketArn(this, 'mappingsBucket', existingBucketArn);
    }
    else {
      console.log('Will create new mappings bucket');
      _mappingsBucket = new Bucket(this, 'mappingsBucket', {
        publicReadAccess: false,
        removalPolicy: RemovalPolicy.DESTROY,
        objectOwnership: ObjectOwnership.BUCKET_OWNER_PREFERRED,
        autoDeleteObjects: true,
      });
    }
    const mappingsBucket = _mappingsBucket;
    
    // check whether to use an existing source bucket
    var _sourceBucket : IBucket;
    if (props?.config.SOURCE_BUCKET) {
      const sourceBucketName = props?.config.SOURCE_BUCKET;
      console.log(`Will use existing source bucket ${sourceBucketName}`);
      const existingBucketArn = `arn:aws:s3:::${sourceBucketName}`;
      _sourceBucket = Bucket.fromBucketArn(this, 'sourceBucket', existingBucketArn);
    }
    else {
      console.log('Will create new source bucket');
      _sourceBucket = new Bucket(this, 'sourceBucket', {
        publicReadAccess: false,
        removalPolicy: RemovalPolicy.RETAIN_ON_UPDATE_OR_DELETE,
        objectOwnership: ObjectOwnership.BUCKET_OWNER_PREFERRED,
      });
    }
    const sourceBucket = _sourceBucket;

    // note: there is no auto-deploy of files from ../source-files 
    // into the bucket, as they are to big for this method

    // check whether to use an existing output bucket
    var _outputBucket : IBucket;
    if (props?.config.OUTPUT_BUCKET) {
      const outputBucketName = props?.config.OUTPUT_BUCKET;
      console.log(`Will use existing output bucket ${outputBucketName}`);
      const existingBucketArn = `arn:aws:s3:::${outputBucketName}`;
      _outputBucket = Bucket.fromBucketArn(this, 'outputBucket', existingBucketArn);
    }
    else {
      console.log('Will create new output bucket');
      _outputBucket = new Bucket(this, 'outputBucket', {
        publicReadAccess: false,
        removalPolicy: RemovalPolicy.RETAIN_ON_UPDATE_OR_DELETE,
        objectOwnership: ObjectOwnership.BUCKET_OWNER_PREFERRED,
      });
    }
    const outputBucket = _outputBucket;

    const lambdaMemoryMB = props?.config.RDFCONVERT_MEMORY ? Number(props?.config.RDFCONVERT_MEMORY) : undefined;
    const lambdaStorageMB = props?.config.RDFCONVERT_STORAGE ? cdk.Size.mebibytes(Number(props.config.RDFCONVERT_STORAGE)) : undefined;
    const lambdaTimeoutMinutes = props?.config.RDFCONVERT_TIMEOUT ? cdk.Duration.minutes(Number(props.config.RDFCONVERT_TIMEOUT)) : undefined;
    const mappingsPath = props?.config.MAPPINGS_PREFIX || '';

    // RDF conversion lambda
    const rdfConversionLambda = new ConvertToRDFLambda(this, 'ConvertToRDFLambda', {
      lambdaMemoryMB: lambdaMemoryMB,
      lambdaStorageMB: lambdaStorageMB,
      lambdaTimeoutMinutes: lambdaTimeoutMinutes,
      sourceBucket: sourceBucket,
      mappingsBucket: mappingsBucket,
      mappingsPath: mappingsPath,
      outputBucket: outputBucket,
      runtimeBucket: runtimeBucket
    });
    
    // EC2 instance for ingestion

    const logLevel = new CfnParameter(this, 'logLevel', {
      default: process.env.LOG_LEVEL || 'INFO'
    });
    const sshPubKey = new CfnParameter(this, 'sshPubKey', {
      default: props?.config.SSH_PUB_KEY || undefined
    });
    const instanceType = new CfnParameter(this, 'instanceType', {
      default: props?.config.INSTANCE_TYPE || 't3.xlarge'
    });
    const executionSchedule = props?.config.EXECUTION_SCHEDULE || undefined;

    console.log('Environment:');
    //console.log(process.env);
    console.log('log level:      ' + logLevel.valueAsString);
    console.log('SSH public key: ' + sshPubKey.valueAsString);
    console.log('instance type:  ' + instanceType.valueAsString);
    
    const etlInstanceProps = {
      logLevel: logLevel.valueAsString,
      sshPubKey: sshPubKey.valueAsString || ' ',
      instanceType : instanceType.valueAsString,
    };

    const etlInstance = new ETLInstance(this, 'ingestion', {
      ...etlInstanceProps,
      assetBucket: assetBucket,
      outputBucket: outputBucket
    });

    // Ingestion workflow
    const ingestionWorkflow = new IngestionWorkflow(this, 'IngestionWorkflow', {
      notificationTopic: pipelineEventsTopic,
      sourceBucket: sourceBucket,
      mappingsBucket: mappingsBucket,
      runtimeBucket: runtimeBucket,
      outputBucket: outputBucket,
      processingLambda: rdfConversionLambda.conversionLambda,
      ingestionInstance: etlInstance,
      executionSchedule: executionSchedule,
      mappingsPath: props?.config.MAPPINGS_PREFIX,
      sourcePrefix: props?.config.SOURCE_PREFIX,
      sourcePattern: props?.config.SOURCE_PATTERN,
    });

    // bucket names
    new CfnOutput(this, 'assetBucketName', {
      value: `${assetBucket.bucketName}`,
    });
    new CfnOutput(this, 'runtimeBucketName', {
      value: `${runtimeBucket.bucketName}`,
    });
    new CfnOutput(this, 'mappingsBucketName', {
      value: `${mappingsBucket.bucketName}`,
    });
    new CfnOutput(this, 'sourceBucketName', {
      value: `${sourceBucket.bucketName}`,
    });
    new CfnOutput(this, 'outputBucketName', {
      value: `${outputBucket.bucketName}`,
    });
  }
}
